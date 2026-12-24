//! Tests that a create on its own node leaves in one commit what a marker and the projection
//! leave, whatever repeats it or comes between its storage calls.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::keyspaces::PENDING_PROJECTION_KEYSPACE;
use aruna_core::metadata::ProfileValidationState;
use aruna_core::storage_entries::{
    graph_lifecycle_entry, pending_projection_target, placement_fence_key,
};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{
    assert_serial, read_value, scan_prefix, test_context, write_entries, write_value,
};
use aruna_storage::storage::memory::MemoryStorage;

use super::tests::{actor, realm_config};
use super::*;
use crate::metadata::projection::{
    MetadataProjectionError, ProjectEventsOperation, ReplayPageOperation,
};

const NOW_MS: u64 = 1_700_000_100_000;

/// An operation at one time and with the ids of one seed, so that two nodes make equal rows.
#[derive(Debug, PartialEq)]
struct Pinned<O>(O, u128);

impl<O: Operation> Operation for Pinned<O> {
    type Output = O::Output;
    type Error = O::Error;

    fn stamp(&mut self, _now_ms: u64) {
        self.0.stamp(NOW_MS);
    }

    fn seed(&mut self, _entropy: u128) {
        self.0.seed(self.1);
    }

    fn transaction(&self) -> TransactionMode {
        self.0.transaction()
    }

    fn first(&mut self) -> Result<Next<O::Output>, O::Error> {
        self.0.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<O::Output>, O::Error> {
        self.0.next(result)
    }
}

/// The next random number below `bound`.
fn below(random: &mut u64, bound: u64) -> u64 {
    *random = random
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (*random >> 33) % bound
}

/// A realm of four servers with one to three copies, before or after its first candidate map.
fn realm(random: &mut u64) -> (Actor, RealmConfigDocument) {
    let actor = actor(RealmId([5; 32]), 5);
    let mut config = realm_config(&actor);
    config.strategies[0].replica_count = Some(1 + below(random, 3) as u32);
    if below(random, 3) > 0 {
        config.snapshot_candidate_map();
    }
    (actor, config)
}

fn realm_rows(actor: &Actor, config: &RealmConfigDocument) -> Vec<(&'static str, Key, Value)> {
    let target = DocumentTarget::RealmConfig {
        realm_id: actor.realm_id,
    };
    let bytes = config.to_bytes(actor).expect("the config encodes");
    vec![(
        target.storage_keyspace(),
        target.storage_key(),
        bytes.to_vec().into(),
    )]
}

async fn node(actor: &Actor, config: &RealmConfigDocument) -> DriverContext {
    let storage = MemoryStorage::open();
    write_entries(&storage, realm_rows(actor, config)).await;
    test_context(storage)
}

/// A create of a scaffold, a crate, one with a Profile or a Profile itself, public or not, with or
/// without a message.
fn random_create(
    random: &mut u64,
    (actor, realm): (&Actor, &RealmConfigDocument),
    document_id: Option<Ulid>,
) -> CreateDocumentOperation {
    let group_id = Ulid::from_parts(3, u128::from(below(random, 2)));
    let kind = below(random, 5);
    let folder = if kind == 4 { "profiles" } else { "datasets" };
    let path = format!("{folder}/{}", below(random, 4));
    let document_id = document_id.unwrap_or_else(|| {
        let placed = resolve_create_placement(realm, actor, group_id, &path, false);
        let (handle, placement) = placed.expect("the node holds a bucket");
        let mut ids = IdMint::new(u128::from(below(random, u64::MAX >> 33)) << 40);
        let minted = mint_document_id(handle, &placement, &mut ids, NOW_MS);
        minted.expect("an id").as_ulid()
    });
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    let root = match kind {
        3 => r#""@type": "Dataset", "conformsTo": {"@id": "https://example.org/profile"}"#,
        4 => r#""@type": ["Dataset", "http://www.w3.org/ns/dx/prof/Profile"]"#,
        _ => r#""@type": "Dataset""#,
    };
    let payload = match kind {
        0 | 1 => CreateDocumentPayload::Scaffold {
            name: "Rows".to_string(),
            description: "Written by the create".to_string(),
            date_published: "2026-01-01".to_string(),
            license: None,
        },
        _ => CreateDocumentPayload::RoCrate {
            jsonld: format!(
                r#"{{"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
                    {{"@id": "ro-crate-metadata.json", "about": {{"@id": "{graph_iri}"}}}},
                    {{"@id": "{graph_iri}", {root}, "name": "Rows"}}]}}"#
            ),
        },
    };
    let create = CreateDocumentOperation::new_generated_id(CreateDocumentConfig {
        actor: actor.clone(),
        group_id,
        document_id,
        document_path: path,
        public: below(random, 2) == 0,
        payload,
    });
    let message = (below(random, 2) == 0).then(|| "First version".to_string());
    let mut create = create.with_message(message);
    if create.route_profile_status.is_none() || below(random, 4) == 0 {
        let mut status = not_profiled_status(document_id);
        status.state = ProfileValidationState::Valid;
        create.route_profile_status = Some(status);
    }
    create
}

/// Commits `create`, again after each lost conflict: with its rows on its `own` node, or with a
/// marker for the projection on another one.
async fn commit(
    context: &DriverContext,
    (create, entropy): (&CreateDocumentOperation, u128),
    own: bool,
) -> Result<CreateDocumentResult, CreateDocumentError> {
    let node = match own {
        true => create.config.actor.node_id,
        false => iroh::SecretKey::from_bytes(&[99; 32]).public(),
    };
    loop {
        let commit = create.fresh_copy().on_node(Some(node)).commit_operation();
        match drive(Pinned(commit, entropy), context).await {
            Err(CreateDocumentError::StorageError(StorageError::TransactionConflict)) => {}
            created => return created,
        }
    }
}

/// Projects the events whose markers are left, and tells how many.
async fn project(context: &DriverContext, actor: &Actor) -> Result<usize, MetadataProjectionError> {
    let storage = &context.storage_handle;
    let markers = scan_prefix(storage, PENDING_PROJECTION_KEYSPACE, &[]).await;
    for (key, _) in &markers {
        let (document_id, _) = pending_projection_target(key).expect("a marker");
        let event = read_value(
            storage,
            EVENT_LOG_KEYSPACE,
            create_event_key(document_id).to_vec(),
        )
        .await;
        let event = postcard::from_bytes(&event.expect("the event is logged")).expect("decodes");
        let project = ProjectEventsOperation::new(vec![event], Some(actor.node_id));
        drive(Pinned(project, 0), context).await?;
    }
    Ok(markers.len())
}

fn rows(context: &DriverContext) -> BTreeMap<(&'static str, Key), Value> {
    MemoryStorage::rows(&context.storage_handle)
        .into_iter()
        .collect()
}

// Random creates, also of a path or an id that is taken, leave the same rows byte for byte and
// the same answers in both ways, however late the projection comes.
#[tokio::test]
async fn own_rows_match() {
    let (mut accepted, mut refused, mut repeated) = (0, 0, 0);
    let (mut tagged, mut profiles) = (0, 0);
    for seed in 1..=40 {
        let mut random = seed;
        let (actor, realm) = realm(&mut random);
        let (own, marked) = (node(&actor, &realm).await, node(&actor, &realm).await);
        let mut made: Vec<CreateDocumentOperation> = Vec::new();
        let (before, mut projected) = (accepted, 0);
        for turn in 0..12u128 {
            let earlier = made.get(below(&mut random, 12) as usize);
            let create = match (earlier, below(&mut random, 2)) {
                (Some(earlier), 0) => earlier.fresh_copy(),
                (earlier, _) => {
                    let document_id = earlier.map(|earlier| earlier.config.document_id);
                    random_create(&mut random, (&actor, &realm), document_id)
                }
            };
            let run = (&create, u128::from(seed) << 80 | turn << 40);
            let created = commit(&own, run, true).await;
            assert_eq!(created, commit(&marked, run, false).await, "seed {seed}");
            match &created {
                Ok(created) if made.iter().any(|made| made.config == create.config) => {
                    repeated += 1;
                    assert_eq!(created.record.document_id, create.config.document_id);
                }
                Ok(_) => {
                    accepted += 1;
                    let root = create.root.as_ref();
                    tagged += usize::from(root.is_some_and(|root| !root.tags.is_empty()));
                    profiles += usize::from(root.is_some_and(|root| root.is_profile));
                }
                Err(error) => {
                    assert_eq!(error, &CreateDocumentError::DocumentAlreadyExists);
                    refused += 1;
                }
            }
            made.push(create);
            if below(&mut random, 2) == 0 {
                projected += project(&marked, &actor).await.expect("it projects");
            }
        }
        projected += project(&marked, &actor).await.expect("it projects");
        assert_eq!(projected, accepted - before, "each left its marker");
        assert_eq!(project(&own, &actor).await, Ok(0), "no marker is left");
        assert_eq!(rows(&own), rows(&marked), "seed {seed}");
    }
    assert!(
        accepted > 100 && refused > 20 && repeated > 20,
        "{accepted} accepted, {refused} refused, {repeated} repeated"
    );
    assert!(
        tagged > 20 && profiles > 20,
        "{tagged} with a Profile, {profiles} Profiles"
    );
}

// The event of a create that comes back, or that the start reads again from the log, finds all of
// its rows and changes none.
#[tokio::test]
async fn own_event_again() {
    let mut random = 3;
    let (actor, realm) = realm(&mut random);
    let context = node(&actor, &realm).await;
    let mut events = Vec::new();
    for turn in 1..=8u128 {
        let create = random_create(&mut random, (&actor, &realm), None);
        commit(&context, (&create, turn << 40), true).await.unwrap();
        let key = create_event_key(create.config.document_id);
        let event = read_value(&context.storage_handle, EVENT_LOG_KEYSPACE, key.to_vec()).await;
        events.push(postcard::from_bytes(&event.unwrap()).unwrap());
    }
    let left = rows(&context);
    let again = ProjectEventsOperation::new(events, Some(actor.node_id));
    drive(again, &context).await.expect("it projects");
    assert_eq!(rows(&context), left);
    let replay = ReplayPageOperation::new(None, Some(actor.node_id));
    drive(replay, &context).await.expect("the log is read");
    assert_eq!(rows(&context), left);
}

/// Runs a create on its own node with `between` before any of its storage calls: what is left is
/// what one of the two orders leaves. A create behind `between` ends with `expected`, and leaves
/// what the projection leaves for it.
async fn assert_noticed(
    between: impl AsyncFn(&DriverContext, &CreateDocumentOperation),
    expected: Result<(), CreateDocumentError>,
) {
    let mut random = 1;
    let (actor, mut realm) = realm(&mut random);
    realm.snapshot_candidate_map();
    let create = random_create(&mut random, (&actor, &realm), None);
    let mut left = Vec::new();
    for own in [true, false] {
        let context = node(&actor, &realm).await;
        between(&context, &create).await;
        let created = commit(&context, (&create, 1 << 40), own).await;
        assert_eq!(created.map(drop), expected);
        project(&context, &actor).await.expect("it projects");
        left.push(rows(&context));
    }
    assert_eq!(left[0], left[1]);
    let one = async |context: DriverContext| {
        let _ = commit(&context, (&create, 1 << 40), true).await;
        let _ = project(&context, &actor).await;
    };
    let two = async |context: DriverContext| between(&context, &create).await;
    assert_serial(&realm_rows(&actor, &realm), one, two).await;
}

#[tokio::test]
async fn deletion_is_noticed() {
    let between = async |context: &DriverContext, create: &CreateDocumentOperation| {
        let config = &create.config;
        let tombstone = GraphLifecycleRecord::deleted(
            MetadataRegistryRecord::graph_iri_for(config.document_id),
            config.actor.realm_id,
            config.group_id,
            config.document_id,
            9,
        );
        let entry = graph_lifecycle_entry(&tombstone).unwrap();
        write_entries(&context.storage_handle, vec![entry]).await;
    };
    assert_noticed(between, Ok(())).await;
}

#[tokio::test]
async fn closed_bucket_noticed() {
    let between = async |context: &DriverContext, create: &CreateDocumentOperation| {
        let config = &create.config;
        let storage = &context.storage_handle;
        let target = DocumentTarget::RealmConfig {
            realm_id: config.actor.realm_id,
        };
        let realm = read_value(
            storage,
            target.storage_keyspace(),
            target.storage_key().to_vec(),
        )
        .await;
        let realm = RealmConfigDocument::from_bytes(&realm.unwrap()).unwrap();
        let (realm_id, group_id) = (config.actor.realm_id, Some(config.group_id));
        let placement = resolve_metadata_id(&realm, realm_id, group_id, config.document_id);
        let key = placement_fence_key(&realm_id, &placement.unwrap());
        let closed = u64::MAX.to_be_bytes().to_vec();
        let space = aruna_core::keyspaces::WRITE_FENCE_KEYSPACE;
        write_value(storage, space, key, closed).await;
    };
    assert_noticed(between, Err(CreateDocumentError::PlacementFenced)).await;
}

// Two creates of one id: the first one wins whole, and nothing of the other one is left.
#[tokio::test]
async fn same_id_once() {
    let between = async |context: &DriverContext, create: &CreateDocumentOperation| {
        let mut other = create.fresh_copy();
        other.config.document_path = "datasets/other".to_string();
        let _ = commit(context, (&other, 2 << 40), true).await;
    };
    assert_noticed(between, Err(CreateDocumentError::DocumentAlreadyExists)).await;
}

// Only the authority of an id takes its create, so two nodes never accept one id each.
#[tokio::test]
async fn other_node_refuses() {
    let mut random = 1;
    let (actor, realm) = realm(&mut random);
    let create = random_create(&mut random, (&actor, &realm), None);
    for seed in 20..23 {
        let mut other = create.fresh_copy();
        other.config.actor = super::tests::actor(actor.realm_id, seed);
        let context = node(&actor, &realm).await;
        let before = rows(&context);
        for own in [true, false] {
            let refused = commit(&context, (&other, 1 << 40), own).await;
            assert_eq!(refused, Err(CreateDocumentError::HoldsNoBucket));
            assert_eq!(rows(&context), before);
        }
    }
}

// A document the node has a registry row of, but no create, is left to the projection, which knows
// whether the older or the newer record stays.
#[tokio::test]
async fn known_document_left() {
    let mut random = 1;
    let (actor, realm) = realm(&mut random);
    let create = random_create(&mut random, (&actor, &realm), None);
    for updated_at_ms in [1, NOW_MS + 1] {
        let mut left = Vec::new();
        for own in [true, false] {
            let context = node(&actor, &realm).await;
            let known = MetadataRegistryRecord {
                updated_at_ms,
                last_event_id: Ulid::from_parts(updated_at_ms, 1),
                ..create
                    .commit_operation()
                    .build_record(vec![actor.node_id], PlacementRef::NIL)
            };
            let entries = aruna_core::storage_entries::registry_write_entries(&known).unwrap();
            write_entries(&context.storage_handle, entries).await;
            commit(&context, (&create, 1 << 40), own).await.unwrap();
            assert_eq!(project(&context, &actor).await, Ok(1), "a marker is left");
            left.push(rows(&context));
        }
        assert_eq!(left[0], left[1]);
    }
}

// The caches hear of the new row before the caller does, and both drains behind it are woken. The
// projection has nothing to do, so it sleeps on.
#[test]
fn own_create_wakes() {
    let mut random = 1;
    let (actor, realm) = realm(&mut random);
    let create = random_create(&mut random, (&actor, &realm), None);
    let mut commit = create.on_node(Some(actor.node_id)).commit_operation();
    commit.stamp(NOW_MS);
    let Ok(Next::Call(IoCall::Read(reads))) = commit.first() else {
        panic!("expected the fence reads");
    };
    assert_eq!(reads.len(), 5);
    let (_, _, config) = realm_rows(&actor, &realm).remove(0);
    let mut turn = commit.next(IoResult::Values(vec![None, Some(config), None, None, None]));
    if let Ok(Next::Call(IoCall::Read(_))) = turn {
        turn = commit.next(IoResult::Values(vec![None]));
    }
    assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
    let Ok(Next::Then { output, calls }) = commit.next(IoResult::Done) else {
        panic!("expected the created document");
    };
    let news = MetadataEffect::CacheRecords {
        records: vec![output.record],
        generation: None,
    };
    let wakes = [
        metadata_call(news),
        IoCall::Effect(Box::new(schedule_drain_effect())),
        IoCall::Effect(Box::new(schedule_materialization())),
    ];
    assert_eq!(calls, wakes);
}

// A repeated create whose event still waits for its projection wakes that one, not the outbox.
#[tokio::test]
async fn retry_wakes_projection() {
    let mut random = 1;
    let (actor, realm) = realm(&mut random);
    let context = node(&actor, &realm).await;
    let create = random_create(&mut random, (&actor, &realm), None);
    let created = commit(&context, (&create, 1 << 40), false).await;
    let mut retry = create.on_node(Some(actor.node_id)).commit_operation();
    let Ok(Next::Call(IoCall::Read(reads))) = retry.first() else {
        panic!("expected the fence reads");
    };
    let left = rows(&context);
    let values = reads.iter().map(|read| left.get(read).cloned()).collect();
    let Ok(Next::Then { output, calls }) = retry.next(IoResult::Values(values)) else {
        panic!("expected the accepted document");
    };
    assert_eq!(Ok(output), created);
    let wakes = [
        IoCall::Effect(Box::new(schedule_projection(Duration::ZERO))),
        IoCall::Effect(Box::new(schedule_materialization())),
    ];
    assert_eq!(calls, wakes);
}
