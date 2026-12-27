//! Tests that every node answers lists, paths, searches and reads by id as one node that holds
//! every document would, while the documents and their registry live on the holders only.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use aruna::inbound::initialize_held_holder;
use aruna_api::monitoring::{Readiness, StartWait};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::DOCUMENT_LIFECYCLE_KEYSPACE;
use aruna_core::metadata::api::UpdateDocumentMutation;
use aruna_core::metadata::{AuthToken, MetadataSearchHit};
use aruna_core::placement::cover::document_shard;
use aruna_core::storage_entries::document_lifecycle_key;
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::path_claim::{PathClaimRecord, resolve_path_claim};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::placement::transition::TransitionLimits;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::{MetaResourceId, StructuredId};
use aruna_core::time::unix_timestamp_millis;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::api::MetadataApiError;
use aruna_ops_data::metadata::api::document_query::DocumentQueryOperation;
use aruna_ops_data::metadata::api::export_types::GetVisibleRequest;
use aruna_ops_data::metadata::api::list::ListVisibleOperation;
use aruna_ops_data::metadata::api::list_types::{
    ListVisibleRequest, ListVisibleResult, MetadataListOrder,
};
use aruna_ops_data::metadata::api::path::LookupPathOperation;
use aruna_ops_data::metadata::api::path_types::MetadataLookupRequest;
use aruna_ops_data::metadata::api::read_types::{ApiQueryMode, DocumentQueryRequest};
use aruna_ops_data::metadata::api::realm_search::search_metadata;
use aruna_ops_data::metadata::api::search_types::MetadataSearchRequest;
use aruna_ops_data::metadata::create_document::mint_local_document;
use aruna_ops_data::metadata::record_reads::DocumentRecordOperation;
use aruna_ops_data::metadata::shard_sweep::{ShardSweep, ShardSweepOperation};
use aruna_ops_identity::realm::mutate_placement::RealmPlacementMutation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_runner::testing::scan_prefix;
use aruna_scheduler::shutdown::Shutdown;
use futures_util::future::try_join_all;
use ulid::Ulid;

use crate::convergence::wait_for_convergence;
use crate::metadata_calls::{get_metadata_routed, route_metadata_delete, route_metadata_update};
use crate::topology::{TestNode, TestResult, Topology, node_targets, stop_node, wait_until};

const NODES: usize = 6;
const COPIES: u32 = 3;
/// The default of a realm, with which every node leads some, as it must for its own creates.
const SHARDS: u32 = 64;
/// The word every document of these tests holds, for a search that finds them all.
const COMMON_WORD: &str = "zebrafinch";

type Node = (NodeId, Arc<DriverContext>);

/// A document as a node that holds everything knows it.
#[derive(Clone, Debug)]
struct Known {
    record: MetadataRegistryRecord,
    alive: bool,
}

/// What a node that holds every document would answer.
#[derive(Default)]
struct Model {
    documents: BTreeMap<Ulid, Known>,
    /// The groups each user may read; other users see public documents only.
    readable: BTreeMap<UserId, BTreeSet<Ulid>>,
}

impl Model {
    fn learn(&mut self, record: MetadataRegistryRecord) {
        let known = Known {
            record,
            alive: true,
        };
        self.documents.insert(known.record.document_id, known);
    }

    fn alive(&self) -> impl Iterator<Item = &MetadataRegistryRecord> {
        let alive = self.documents.values().filter(|known| known.alive);
        alive.map(|known| &known.record)
    }

    fn shows(&self, user: Option<UserId>, record: &MetadataRegistryRecord) -> bool {
        record.public
            || user
                .and_then(|user| self.readable.get(&user))
                .is_some_and(|groups| groups.contains(&record.group_id))
    }

    fn listed(&self, user: Option<UserId>, order: MetadataListOrder) -> Vec<Ulid> {
        let mut shown: Vec<_> = self
            .alive()
            .filter(|record| self.shows(user, record))
            .collect();
        match order {
            MetadataListOrder::Created => shown.sort_by_key(|record| record.document_id),
            MetadataListOrder::Recent => shown.sort_by_key(|record| {
                std::cmp::Reverse((record.updated_at_ms, record.document_id))
            }),
        }
        shown.iter().map(|record| record.document_id).collect()
    }

    /// The document a path resolves to; a winner the user may not read hides the path.
    fn resolved(&self, user: Option<UserId>, group_id: Ulid, path: &str) -> Option<Ulid> {
        let claims: Vec<_> = self
            .alive()
            .filter(|record| record.group_id == group_id && record.document_path == path)
            .map(|record| PathClaimRecord {
                document_id: MetaResourceId::from_bytes(record.document_id.to_bytes())
                    .expect("a structured id"),
                establishing_event_id: record.establishing_event_id,
                requested_path: record.document_path.clone(),
            })
            .collect();
        let winner = resolve_path_claim(&claims)?.winner.document_id.as_ulid();
        let record = &self.documents.get(&winner)?.record;
        self.shows(user, record).then_some(winner)
    }
}

/// A reproducible sequence of choices.
struct Choices(u64);

impl Choices {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = (self.0)
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) as usize) % limit
    }

    fn pick<'a, T>(&mut self, from: &'a [T]) -> &'a T {
        &from[self.below(from.len())]
    }
}

fn caller(realm: &Topology, user: Option<UserId>) -> Option<AuthContext> {
    user.map(|user| realm.auth_for(user))
}

async fn list(
    (node, context): &Node,
    realm_id: RealmId,
    auth: Option<AuthContext>,
    order: MetadataListOrder,
) -> Result<ListVisibleResult, MetadataApiError> {
    let request = ListVisibleRequest {
        group_id: None,
        path_prefix: None,
        include_summary: false,
        limit: Some(100),
        after: None,
        offset: None,
        order,
        auth,
        bearer_token: None,
    };
    let list = ListVisibleOperation::new((realm_id, Some(*node)), request);
    drive(list, context.as_ref()).await
}

fn ids(page: &ListVisibleResult) -> Vec<Ulid> {
    let records = page.documents.iter().map(|document| &document.record);
    records.map(|record| record.document_id).collect()
}

async fn lookup(
    (node, context): &Node,
    realm_id: RealmId,
    auth: Option<AuthContext>,
    (group_id, path): (Ulid, &str),
) -> Result<Ulid, MetadataApiError> {
    let request = MetadataLookupRequest {
        group_id,
        document_path: path.to_string(),
        auth,
    };
    let lookup = LookupPathOperation::new(realm_id, request, None, Some(*node));
    let found = drive(lookup, context.as_ref()).await?;
    Ok(found.winner.document_id)
}

async fn read(
    (_, context): &Node,
    realm_id: RealmId,
    auth: Option<AuthContext>,
    document_id: Ulid,
) -> Result<MetadataRegistryRecord, MetadataApiError> {
    let token = auth.clone().map(AuthToken::internal);
    let request = GetVisibleRequest { document_id, auth };
    get_metadata_routed(context, realm_id, request, token).await
}

/// The documents a search across the realm finds, over all of its pages.
async fn search(
    node: &Node,
    realm: &Topology,
    user: Option<UserId>,
) -> Result<BTreeSet<String>, MetadataApiError> {
    let hits = search_word(node, realm, user, COMMON_WORD).await?;
    Ok(hits.into_iter().map(|hit| hit.document_id).collect())
}

async fn search_word(
    (node, context): &Node,
    realm: &Topology,
    user: Option<UserId>,
    word: &str,
) -> Result<Vec<MetadataSearchHit>, MetadataApiError> {
    let mut found = Vec::new();
    let mut cursor = None;
    loop {
        let request = MetadataSearchRequest {
            auth: caller(realm, user),
            bearer_token: user.map(|user| realm.bearer_string_for(user)),
            graph_iris: None,
            query: word.to_string(),
            conforms_to: None,
            group_id: None,
            limit: Some(20),
            cursor,
            mode: Some(ApiQueryMode::Distributed),
            target_nodes: None,
        };
        let page = drive(
            search_metadata(realm.realm_id, *node, request),
            context.as_ref(),
        )
        .await?;
        assert_eq!(page.fanout_stats.nodes_failed, 0, "every shard is searched");
        found.extend(page.hits);
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(found),
        }
    }
}

async fn create(
    realm: &Topology,
    origin: &TestNode,
    group_id: Ulid,
    path: &str,
) -> TestResult<MetadataRegistryRecord> {
    let document_id = mint_local_document(
        &realm.config,
        &realm.actor(origin),
        group_id,
        path,
        &mut crate::fresh_ids(),
        unix_timestamp_millis(),
    )?
    .as_ulid();
    realm
        .create_document(origin, group_id, document_id, path, COMMON_WORD)
        .await?;
    let read = DocumentRecordOperation::new(document_id);
    let record = drive(read, origin.context.as_ref()).await?;
    Ok(record.expect("the author holds what it creates"))
}

/// How many answers still differ from the model. An answer may lag behind, but it never lists the
/// same document twice.
async fn differences(
    realm: &Topology,
    nodes: &[Node],
    users: &[Option<UserId>],
    model: &Model,
    paths: &BTreeSet<(Ulid, String)>,
) -> TestResult<usize> {
    let mut wrong = 0;
    for (index, node) in nodes.iter().enumerate() {
        for user in users {
            let auth = caller(realm, *user);
            for order in [MetadataListOrder::Created, MetadataListOrder::Recent] {
                let page = list(node, realm.realm_id, auth.clone(), order).await?;
                let listed = ids(&page);
                assert_eq!(listed.iter().collect::<HashSet<_>>().len(), listed.len());
                let expected = model.listed(*user, order);
                let total = (page.total_estimate, page.complete);
                wrong += usize::from(listed != expected);
                wrong += usize::from(total != (Some(expected.len()), true));
            }
            for (group_id, path) in paths {
                let found = lookup(node, realm.realm_id, auth.clone(), (*group_id, path)).await;
                let expected =
                    (model.resolved(*user, *group_id, path)).ok_or(MetadataApiError::NotFound);
                wrong += usize::from(found != expected);
            }
            // Each document is read by id on a node of its own choice per user.
            for (position, known) in model.documents.values().enumerate() {
                if position % nodes.len() != index {
                    continue;
                }
                let id = known.record.document_id;
                let found = read(node, realm.realm_id, auth.clone(), id).await;
                let shown = known.alive && model.shows(*user, &known.record);
                let same = match &found {
                    Ok(record) => shown && record.last_event_id == known.record.last_event_id,
                    Err(error) => !shown && *error == MetadataApiError::NotFound,
                };
                wrong += usize::from(!same);
            }
        }
    }
    Ok(wrong)
}

async fn searches_differ(
    realm: &Topology,
    nodes: &[Node],
    users: &[Option<UserId>],
    model: &Model,
) -> TestResult<usize> {
    let mut wrong = 0;
    for node in nodes {
        for user in users {
            let found = search(node, realm, *user).await?;
            let expected: BTreeSet<_> = (model.listed(*user, MetadataListOrder::Created))
                .into_iter()
                .map(|id| id.to_string())
                .collect();
            wrong += usize::from(found != expected);
        }
    }
    Ok(wrong)
}

async fn settle(
    realm: &Topology,
    nodes: &[Node],
    users: &[Option<UserId>],
    model: &Model,
) -> TestResult<()> {
    let paths = (model.documents.values())
        .map(|known| (known.record.group_id, known.record.document_path.clone()))
        .collect();
    let paths = &paths;
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "the answers never matched a node that holds everything",
        || differences(realm, nodes, users, model, paths),
    )
    .await?;
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "the searches never matched a node that holds everything",
        || searches_differ(realm, nodes, users, model),
    )
    .await
}

fn new_user(realm: &Topology) -> UserId {
    UserId::local(Ulid::generate(), realm.realm_id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_changes_match() -> TestResult<()> {
    let realm = Topology::spawn_sharded(NODES, 0, COPIES, SHARDS).await?;
    let groups = [realm.seed_group().await?, realm.seed_group().await?];
    let (member, stranger) = (new_user(&realm), new_user(&realm));
    realm.grant_group_user(groups[0], member).await?;
    let mut model = Model::default();
    model.readable.insert(realm.user_id, BTreeSet::from(groups));
    model.readable.insert(member, BTreeSet::from([groups[0]]));
    let users = [Some(realm.user_id), Some(member), Some(stranger), None];
    let nodes = node_targets(&realm.nodes);

    let mut choices = Choices(20_261_223);
    for step in 0..60 {
        let node = choices.below(NODES);
        let alive: Vec<_> = model.alive().map(|record| record.document_id).collect();
        match choices.below(10) {
            // Few paths, so several documents claim the same one.
            0..=4 => {
                let path = format!("datasets/random-{}", choices.below(8));
                let group = *choices.pick(&groups);
                let origin = realm.node(node);
                model.learn(create(&realm, origin, group, &path).await?);
            }
            5..=7 if !alive.is_empty() => {
                let id = *choices.pick(&alive);
                let public = choices.below(2) == 0;
                let entity =
                    format!(r#"{{"@id":"./step-{step}.txt","@type":"File","name":"step {step}"}}"#);
                let origin = realm.node(node);
                let updated = route_metadata_update(
                    &origin.context,
                    realm.actor(origin),
                    None,
                    id,
                    Some(public),
                    UpdateDocumentMutation::UpsertDataEntity { jsonld: entity },
                    None,
                    Some(realm.bearer_token()),
                    None,
                )
                .await;
                // A holder that did not hear of the create yet refuses, and nothing changes. A
                // change of a part can close a document, but only a whole save opens one.
                if let Ok(mut record) = updated {
                    record.public &= model.documents[&id].record.public;
                    model.learn(record);
                }
            }
            8 if !alive.is_empty() => {
                let id = *choices.pick(&alive);
                let known = model.documents[&id].record.clone();
                for holder in realm.holders(&known.placement) {
                    let context = &realm.find(holder).context;
                    wait_until("a holder has the last change", holder, || async {
                        last_event(context, id).await == Some(known.last_event_id)
                    })
                    .await?;
                }
                let origin = realm.node(node);
                let token = Some(realm.bearer_token());
                let actor = realm.actor(origin);
                if route_metadata_delete(&origin.context, actor, None, id, token)
                    .await
                    .is_ok()
                {
                    model.documents.get_mut(&id).expect("known").alive = false;
                }
            }
            _ if step == 30 => {
                realm.grant_group_user(groups[1], member).await?;
                model.readable.insert(member, BTreeSet::from(groups));
            }
            _ => {}
        }
    }
    assert!(model.alive().count() > 10 && model.documents.len() > model.alive().count());
    // A node keeps the entries of its own shards only, which the answers must not show.
    settle(&realm, &nodes, &users, &model).await?;
    for (node, context) in &nodes {
        for record in model.alive() {
            let read = DocumentRecordOperation::new(record.document_id);
            let entered = drive(read, context.as_ref()).await?.is_some();
            assert_eq!(entered, realm.is_holder(*node, &record.placement));
        }
    }
    realm.shutdown().await;
    Ok(())
}

/// Creates one document in every shard some node leads, and waits until all holders have it.
async fn seed_documents(realm: &Topology, group_id: Ulid) -> TestResult<Model> {
    let mut model = Model::default();
    model
        .readable
        .insert(realm.user_id, BTreeSet::from([group_id]));
    for index in 0..NODES * 6 {
        let path = format!("datasets/seed-{index}");
        let origin = realm.node(index % NODES);
        model.learn(create(realm, origin, group_id, &path).await?);
    }
    let nodes = node_targets(&realm.nodes);
    settle(realm, &nodes, &[Some(realm.user_id)], &model).await?;
    for known in model.documents.values() {
        for holder in realm.holders(&known.record.placement) {
            let node = realm.find(holder);
            wait_until("a document reaches its holder", holder, || {
                entered(&node.context, known.record.document_id)
            })
            .await?;
        }
    }
    Ok(model)
}

async fn entered(context: &DriverContext, document_id: Ulid) -> bool {
    let read = DocumentRecordOperation::new(document_id);
    drive(read, context)
        .await
        .is_ok_and(|record| record.is_some())
}

/// The newest change of a document that this node shows.
async fn last_event(context: &DriverContext, document_id: Ulid) -> Option<Ulid> {
    let read = DocumentRecordOperation::new(document_id);
    let record = drive(read, context).await.ok()??;
    Some(record.last_event_id)
}

/// Changes a document on a holder itself, which has its record.
async fn change_part(
    realm: &Topology,
    node: &TestNode,
    document_id: Ulid,
    word: &str,
) -> TestResult<MetadataRegistryRecord> {
    let jsonld = format!(r#"{{"@id":"./{word}.txt","@type":"File","name":"{word}"}}"#);
    let held = drive(DocumentRecordOperation::new(document_id), &node.context).await?;
    let updated = route_metadata_update(
        &node.context,
        realm.actor(node),
        held.as_ref(),
        document_id,
        None,
        UpdateDocumentMutation::UpsertDataEntity { jsonld },
        None,
        Some(realm.bearer_token()),
        None,
    );
    Ok(updated.await?)
}

/// Deletes a document on a holder itself, which has its record.
async fn delete_at(realm: &Topology, node: &TestNode, document_id: Ulid) -> TestResult<()> {
    let token = Some(realm.bearer_token());
    let actor = realm.actor(node);
    let held = drive(DocumentRecordOperation::new(document_id), &node.context).await?;
    assert!(held.is_some(), "the holder deletes what it has");
    route_metadata_delete(&node.context, actor, held.as_ref(), document_id, token).await?;
    Ok(())
}

/// What a holder keeps about the deletions of a document, whether they hide it or not.
async fn deletion_row(node: &TestNode, document_id: Ulid) -> Vec<u8> {
    let key = document_lifecycle_key(document_id);
    let storage = &node.context.storage_handle;
    let rows = scan_prefix(storage, DOCUMENT_LIFECYCLE_KEYSPACE, &key).await;
    rows.first()
        .map(|(_, row)| row.to_vec())
        .unwrap_or_default()
}

// One of three holders is away and takes a change, while another one deletes the dataset. Once the
// change arrives, the dataset is back on every node with that change: reads by id, lists, paths,
// searches and queries agree. A later deletion ends it everywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_change_returns() -> TestResult<()> {
    let realm = Topology::spawn_sharded(NODES, 0, COPIES, SHARDS).await?;
    let group_id = realm.seed_group().await?;
    let nodes = node_targets(&realm.nodes);
    let users = [Some(realm.user_id), None];
    let mut model = Model::default();
    let readable = BTreeSet::from([group_id]);
    model.readable.insert(realm.user_id, readable);
    let record = create(&realm, realm.node(0), group_id, "datasets/late").await?;
    let id = record.document_id;
    let holders = realm.holders(&record.placement);
    model.learn(record);
    settle(&realm, &nodes, &users, &model).await?;

    let [deleter, other, late] = holders[..] else {
        panic!("three holders have the dataset");
    };
    let late = realm.find(late);
    realm.hold_tasks(late.node_id()).await;
    let changed = change_part(&realm, late, id, "latecomer").await?;
    delete_at(&realm, realm.find(deleter), id).await?;
    for holder in [deleter, other] {
        let context = &realm.find(holder).context;
        wait_until("the deletion hides the dataset", holder, || async {
            !entered(context, id).await
        })
        .await?;
    }
    assert!(
        entered(&late.context, id).await,
        "the change is not out yet"
    );

    realm.resume_tasks(late.node_id()).await;
    model.learn(changed);
    settle(&realm, &nodes, &users, &model).await?;
    for node in &nodes {
        let query = DocumentQueryRequest {
            document_id: id,
            auth: Some(realm.auth_context()),
            bearer_token: Some(realm.bearer_string()),
            query: "SELECT ?name WHERE { ?file <http://schema.org/name> ?name }".to_string(),
            mode: Some(ApiQueryMode::Distributed),
            allow_partial: false,
        };
        let query = &query;
        wait_until("a query shows the change", node.0, || async {
            let query = DocumentQueryOperation::new(realm.realm_id, node.0, query.clone());
            let answer = drive(query, node.1.as_ref()).await;
            answer.is_ok_and(|answer| format!("{:?}", answer.results).contains("latecomer"))
        })
        .await?;
    }
    let kept = deletion_row(realm.find(deleter), id).await;
    assert!(!kept.is_empty(), "what the deletion had seen stays known");
    for holder in [other, late.node_id()] {
        assert_eq!(deletion_row(realm.find(holder), id).await, kept);
    }

    delete_at(&realm, realm.find(other), id).await?;
    model.documents.get_mut(&id).expect("known").alive = false;
    settle(&realm, &nodes, &users, &model).await?;
    realm.shutdown().await;
    Ok(())
}

// Two holders delete a dataset, and each had seen only its own change. A node that gets the shard
// later learns both deletions from the history of the shard, so it hides the dataset as well. So
// does the holder that left when it is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn later_holder_hides() -> TestResult<()> {
    let mut realm = Topology::spawn_sharded(NODES, 0, COPIES, SHARDS).await?;
    let group_id = realm.seed_group().await?;
    let nodes = node_targets(&realm.nodes);
    let users = [Some(realm.user_id), None];
    let mut model = Model::default();
    let readable = BTreeSet::from([group_id]);
    model.readable.insert(realm.user_id, readable);
    let record = create(&realm, realm.node(0), group_id, "datasets/moved").await?;
    let (id, moved) = (record.document_id, record.placement);
    model.learn(record);
    settle(&realm, &nodes, &users, &model).await?;

    let first = realm.holders(&moved);
    for (holder, word) in first.iter().zip(["one", "other"]) {
        realm.hold_tasks(*holder).await;
        change_part(&realm, realm.find(*holder), id, word).await?;
    }
    for holder in &first[..2] {
        delete_at(&realm, realm.find(*holder), id).await?;
    }
    for holder in &first[..2] {
        realm.resume_tasks(*holder).await;
    }
    model.documents.get_mut(&id).expect("known").alive = false;
    settle(&realm, &nodes, &users, &model).await?;
    // Each holder hides the dataset after its own deletion, so only equal rows hold both.
    wait_until("the holders know both deletions", first[2], || async {
        let [one, other, third] = [0, 1, 2].map(|index| realm.find(first[index]));
        let union = deletion_row(third, id).await;
        deletion_row(one, id).await == union && deletion_row(other, id).await == union
    })
    .await?;
    let union = deletion_row(realm.find(first[2]), id).await;
    assert!(!union.is_empty());

    let leaver = first[0];
    for full in [true, false] {
        let mut entry = (realm.config.placement_entry(leaver).cloned()).expect("a mapped node");
        entry.full = full;
        realm
            .mutate(0, RealmPlacementMutation::UpsertNode(entry))
            .await?;
        let epoch = realm.publish_map(0).await?;
        let limits = TransitionLimits {
            max_incomplete_buckets: 1,
            grace_ms: 0,
        };
        let (strategy, shard) = (moved.strategy_id, vec![moved.shard]);
        let transition = realm
            .start_transition(1, strategy, shard, epoch, limits)
            .await?;
        realm.await_transition(transition).await?;
        assert_eq!(realm.is_holder(leaver, &moved), !full);
        realm.await_release(transition).await?;
        for holder in realm.holders(&moved) {
            let node = realm.find(holder);
            wait_until("a holder knows both deletions", holder, || async {
                deletion_row(node, id).await == union
            })
            .await?;
            assert!(!entered(&node.context, id).await);
        }
        settle(&realm, &nodes, &users, &model).await?;
    }
    realm.shutdown().await;
    Ok(())
}

// Holders that were restored and wait for the others answer no read of another node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_holders_refuse() -> TestResult<()> {
    let realm = Topology::spawn_sharded(NODES, 0, COPIES, SHARDS).await?;
    let group_id = realm.seed_group().await?;
    let record = create(&realm, realm.node(0), group_id, "datasets/waits").await?;
    let holders = realm.holders(&record.placement);
    let nodes = node_targets(&realm.nodes);
    let mut others = nodes.iter().filter(|(node, _)| !holders.contains(node));
    let outside = others.next().expect("a node without the dataset");
    let reads = || async {
        let auth = caller(&realm, Some(realm.user_id));
        read(outside, realm.realm_id, auth, record.document_id).await
    };
    let answers = || async { reads().await.is_ok() };
    wait_until("the dataset is read", outside.0, answers).await?;

    let (readiness, shutdown) = (Readiness::new(), Shutdown::new());
    readiness.set_waiting(Some(StartWait::Restored));
    for holder in &holders {
        initialize_held_holder(
            realm.find(*holder).context.clone(),
            RoCrateLimits::default(),
            BTreeSet::new(),
            JobsRuntime::new(),
            &shutdown,
            readiness.clone(),
        );
    }
    assert_eq!(reads().await, Err(MetadataApiError::ServiceUnavailable));
    readiness.set_waiting(None);
    wait_until("the dataset is read again", outside.0, answers).await?;
    shutdown
        .drain(crate::convergence::NO_PROGRESS_TIMEOUT)
        .await;
    realm.shutdown().await;
    Ok(())
}

// Two of three holders may be gone and every answer stays whole. Without the last holder of a
// shard the answers say that something is missing and never call a lost document unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn holders_down_answered() -> TestResult<()> {
    let realm = Topology::spawn_sharded(NODES, 0, COPIES, SHARDS).await?;
    let group_id = realm.seed_group().await?;
    let model = seed_documents(&realm, group_id).await?;
    let user = Some(realm.user_id);
    let lost = (model.alive().next())
        .map(|record| record.placement)
        .expect("a document");
    let doomed = realm.holders(&lost);
    let nodes = node_targets(&realm.nodes);
    for (down, stopped) in doomed.iter().enumerate() {
        stop_node(realm.find(*stopped)).await;
        let running: Vec<_> = (nodes.iter())
            .filter(|(node, _)| !doomed[..=down].contains(node))
            .cloned()
            .collect();
        let gone = |placement: &PlacementRef| {
            let holders = realm.holders(placement);
            holders
                .iter()
                .all(|holder| doomed[..=down].contains(holder))
        };
        // Every node waits for the silent holders itself, so all are asked at the same time.
        let (realm, model, gone) = (&realm, &model, &gone);
        let asked = running.iter().map(|node| async move {
            let auth = caller(realm, user);
            let page = list(
                node,
                realm.realm_id,
                auth.clone(),
                MetadataListOrder::Created,
            );
            let page = page.await?;
            let expected: Vec<_> = (model.listed(user, MetadataListOrder::Created).into_iter())
                .filter(|id| !gone(&model.documents[id].record.placement))
                .collect();
            assert_eq!(ids(&page), expected, "{down} more holders are down");
            assert_eq!(page.complete, down + 1 < COPIES as usize);

            let known = model.alive().next().expect("a document");
            let path = (group_id, known.document_path.as_str());
            let found = lookup(node, realm.realm_id, auth.clone(), path).await;
            let by_id = read(node, realm.realm_id, auth, known.document_id).await;
            match page.complete {
                true => {
                    assert_eq!(found, Ok(known.document_id));
                    assert_eq!(
                        by_id.map(|record| record.document_id),
                        Ok(known.document_id)
                    );
                }
                false => {
                    assert_eq!(found, Err(MetadataApiError::ServiceUnavailable));
                    assert_eq!(by_id, Err(MetadataApiError::ServiceUnavailable));
                }
            }
            TestResult::Ok(())
        });
        try_join_all(asked).await?;
    }
    realm.shutdown().await;
    Ok(())
}

/// Lists on every node until `stop` is set and checks that no list ever misses or repeats one of
/// the documents that existed before the shard moved. Answers how many lists ran.
async fn watch_lists(
    nodes: Vec<Node>,
    (realm_id, auth): (RealmId, AuthContext),
    before: BTreeSet<Ulid>,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> usize {
    let mut runs = 0;
    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
        for node in &nodes {
            let order = MetadataListOrder::Created;
            let page = list(node, realm_id, Some(auth.clone()), order).await;
            let page = page.expect("a list answers while a shard moves");
            let listed = ids(&page);
            let unique: BTreeSet<_> = listed.iter().copied().collect();
            assert_eq!(unique.len(), listed.len(), "a document is listed twice");
            if page.complete {
                let missing: Vec<_> = before.difference(&unique).collect();
                assert!(missing.is_empty(), "a complete list misses {missing:?}");
            }
            runs += 1;
        }
    }
    runs
}

/// Sweeps the registry of `node` as its own timer does, until it has the newest entry of each
/// document in `shard` if it holds the shard, and else none.
async fn registry_settles(
    realm: &Topology,
    node: NodeId,
    shard: &PlacementRef,
    model: &Model,
) -> TestResult<()> {
    let context = &realm.find(node).context;
    let holds = realm.is_holder(node, shard);
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "the registry never matched the shards of the node",
        || async {
            let mut state = ShardSweep::default();
            for _ in 0..2 {
                let sweep = ShardSweepOperation::new((node, realm.realm_id), state);
                state = drive(sweep, context.as_ref()).await?;
            }
            let mut wrong = 0;
            for record in model.alive().filter(|record| record.placement == *shard) {
                let read = DocumentRecordOperation::new(record.document_id);
                let found = drive(read, context.as_ref()).await?;
                let expected = holds.then_some(record.last_event_id);
                wrong += usize::from(found.map(|record| record.last_event_id) != expected);
            }
            Ok(wrong)
        },
    )
    .await
}

// One holder of a shard leaves and later returns while lists and creates go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moving_shard_listed() -> TestResult<()> {
    let mut realm = Topology::spawn_sharded(NODES, 0, COPIES, SHARDS).await?;
    let group_id = realm.seed_group().await?;
    let mut model = seed_documents(&realm, group_id).await?;
    let user = Some(realm.user_id);
    let moved = (model.alive().next())
        .map(|record| record.placement)
        .expect("a document");
    let changed = (model.alive().next().map(|record| record.document_id)).expect("a document");
    let leaver = realm.holders(&moved)[0];
    let nodes = node_targets(&realm.nodes);
    // A second document of the shard that nobody changes, so no event brings it back later.
    for index in 0.. {
        let path = format!("datasets/untouched-{index}");
        let record = create(&realm, realm.find(leaver), group_id, &path).await?;
        let found = record.placement == moved;
        model.learn(record);
        if found {
            break;
        }
    }
    settle(&realm, &nodes, &[user], &model).await?;
    registry_settles(&realm, leaver, &moved, &model).await?;

    let known: Vec<_> = (model.alive())
        .filter(|record| record.placement == moved)
        .map(|record| record.document_id)
        .collect();
    assert!(known.len() > 1);

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let before = model.alive().map(|record| record.document_id).collect();
    let caller = (realm.realm_id, realm.auth_context());
    let watcher = tokio::spawn(watch_lists(nodes.clone(), caller, before, stop.clone()));

    for full in [true, false] {
        let mut entry = (realm.config.placement_entry(leaver).cloned()).expect("a mapped node");
        entry.full = full;
        realm
            .mutate(0, RealmPlacementMutation::UpsertNode(entry))
            .await?;
        let epoch = realm.publish_map(0).await?;
        let limits = TransitionLimits {
            max_incomplete_buckets: 1,
            grace_ms: 0,
        };
        let (strategy, shard) = (moved.strategy_id, vec![moved.shard]);
        let transition = realm
            .start_transition(1, strategy, shard, epoch, limits)
            .await?;
        let stays = realm.holders(&moved)[1];
        let origin = realm.find(stays);
        let path = format!("datasets/while-moving-{full}");
        model.learn(create(&realm, origin, group_id, &path).await?);
        realm.await_transition(transition).await?;
        assert_eq!(realm.is_holder(leaver, &moved), !full);
        // It counts as a holder again only with the documents it knew before it left.
        for id in known.iter().filter(|_| !full) {
            assert!(entered(&realm.find(leaver).context, *id).await, "{id}");
        }
        realm.await_release(transition).await?;
        // With the released config one more pass takes the leaver off the topic of the shard.
        realm.await_release(transition).await?;
        registry_settles(&realm, leaver, &moved, &model).await?;

        // An event about a document reaches its holders only, and the leaver does not come back
        // with what it knew of the document before it left.
        let origin = realm.find(stays);
        let entity = format!(r#"{{"@id":"./{full}.txt","@type":"File","name":"moved"}}"#);
        let updated = route_metadata_update(
            &origin.context,
            realm.actor(origin),
            None,
            changed,
            Some(true),
            UpdateDocumentMutation::UpsertDataEntity { jsonld: entity },
            None,
            Some(realm.bearer_token()),
            None,
        );
        model.learn(updated.await?);
        settle(&realm, &nodes, &[user], &model).await?;
        match full {
            true => assert!(!entered(&realm.find(leaver).context, changed).await),
            false => registry_settles(&realm, leaver, &moved, &model).await?,
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(watcher.await? > 0);
    realm.shutdown().await;
    Ok(())
}

// Two nodes create the same path at once in different shards; all nodes agree on the winner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_path_agreed() -> TestResult<()> {
    let realm = Topology::spawn_sharded(NODES, 0, COPIES, SHARDS).await?;
    let group_id = realm.seed_group().await?;
    let mut model = Model::default();
    model
        .readable
        .insert(realm.user_id, BTreeSet::from([group_id]));
    let path = "datasets/contested";
    let (left, right) = tokio::join!(
        create(&realm, realm.node(0), group_id, path),
        create(&realm, realm.node(NODES - 1), group_id, path),
    );
    let (left, right) = (left?, right?);
    assert_ne!(left.document_id, right.document_id);
    model.learn(left);
    model.learn(right);
    let nodes = node_targets(&realm.nodes);
    settle(&realm, &nodes, &[Some(realm.user_id)], &model).await?;
    realm.shutdown().await;
    Ok(())
}

/// The word each private revision of a document holds, and the one each public revision holds.
const CLOSED_WORD: &str = "nightjar";
const OPEN_WORD: &str = "skylark";

/// Revision `number` of a document: an even one is private, an odd one is public.
fn turned_crate(record: &MetadataRegistryRecord, number: usize) -> (bool, String) {
    let (public, word) = match number % 2 {
        0 => (false, CLOSED_WORD),
        _ => (true, OPEN_WORD),
    };
    let iri = &record.graph_iri;
    let jsonld = format!(
        r#"{{"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
            {{"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
              "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
              "about": {{"@id": "{iri}"}}}},
            {{"@id": "{iri}", "@type": "Dataset", "name": "{word} {number}",
              "description": "{COMMON_WORD}", "datePublished": "2026-12-23",
              "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}}}]}}"#
    );
    (public, jsonld)
}

/// Reads a document on `node` as everybody may, until `stop`: no answer ever holds the word of a
/// private revision. Tells how many answers held the word of a public one.
async fn read_openly(
    (node, realm): (Node, Arc<Topology>),
    document_id: Ulid,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> usize {
    let mut opened = 0;
    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
        // The text index follows the graph a moment later, so an old word may still find the
        // document, but what a hit shows comes from the graph.
        for hit in (search_word(&node, &realm, None, CLOSED_WORD).await).expect("a search answers")
        {
            let shown = format!("{} {:?}", hit.title, hit.snippet);
            assert!(!shown.contains(CLOSED_WORD), "{shown}");
        }
        let query = DocumentQueryRequest {
            document_id,
            auth: None,
            bearer_token: None,
            query: "SELECT ?name WHERE { ?crate <http://schema.org/name> ?name }".to_string(),
            mode: Some(ApiQueryMode::Distributed),
            allow_partial: false,
        };
        let query = DocumentQueryOperation::new(realm.realm_id, node.0, query);
        match drive(query, node.1.as_ref()).await {
            Ok(answer) => {
                let answer = format!("{:?}", answer.results);
                assert!(!answer.contains(CLOSED_WORD), "{answer}");
                opened += usize::from(answer.contains(OPEN_WORD));
            }
            Err(MetadataApiError::NotFound | MetadataApiError::ServiceUnavailable) => {}
            Err(error) => panic!("a query answers or hides the document: {error:?}"),
        }
        let page = list(&node, realm.realm_id, None, MetadataListOrder::Recent).await;
        let page = page.expect("a list answers");
        assert!(page.documents.iter().all(|listed| listed.record.public));
    }
    opened
}

// While a document turns private and public again and again, no node shows a private revision to
// everybody, and in the end all nodes agree on who may read it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turning_document_guarded() -> TestResult<()> {
    let realm = Arc::new(Topology::spawn_sharded(NODES, 0, COPIES, SHARDS).await?);
    let group_id = realm.seed_group().await?;
    let nodes = node_targets(&realm.nodes);
    let mut model = Model::default();
    model
        .readable
        .insert(realm.user_id, BTreeSet::from([group_id]));
    let record = create(&realm, realm.node(0), group_id, "datasets/turning").await?;
    let users = [Some(realm.user_id), None];
    model.learn(record.clone());
    settle(&realm, &nodes, &users, &model).await?;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let readers = nodes.iter().map(|node| {
        let source = (node.clone(), realm.clone());
        tokio::spawn(read_openly(source, record.document_id, stop.clone()))
    });
    let readers: Vec<_> = readers.collect();
    let holders = realm.holders(&record.placement);
    for number in 0..12 {
        let (public, jsonld) = turned_crate(&record, number);
        let origin = realm.find(holders[0]);
        let updated = route_metadata_update(
            &origin.context,
            realm.actor(origin),
            None,
            record.document_id,
            Some(public),
            UpdateDocumentMutation::ReplaceRoCrate { jsonld },
            None,
            Some(realm.bearer_token()),
            None,
        );
        model.learn(updated.await?);
        // Some revisions follow each other before their graphs are built, others wait.
        if number % 4 > 1 {
            settle(&realm, &nodes, &users, &model).await?;
            wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
                "everybody still finds a private revision by its word",
                || async {
                    let mut found = 0;
                    for node in &nodes {
                        found += search_word(node, &realm, None, CLOSED_WORD).await?.len();
                    }
                    Ok(found)
                },
            )
            .await?;
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut opened = 0;
    for reader in readers {
        opened += reader.await?;
    }
    assert!(opened > 0, "nobody read a public revision");
    let realm = Arc::try_unwrap(realm).map_err(|_| "a reader still uses the realm")?;
    realm.shutdown().await;
    Ok(())
}

// To a caller without rights a hidden document and one that never existed give the same answer
// on every node, also on those that hold the hidden one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hidden_reveals_nothing() -> TestResult<()> {
    let realm = Topology::spawn_sharded(NODES, 0, COPIES, SHARDS).await?;
    let group_id = realm.seed_group().await?;
    let hidden = create(&realm, realm.node(0), group_id, "datasets/hidden").await?;
    let mut model = Model::default();
    model
        .readable
        .insert(realm.user_id, BTreeSet::from([group_id]));
    model.learn(hidden.clone());
    let nodes = node_targets(&realm.nodes);
    settle(&realm, &nodes, &[Some(realm.user_id)], &model).await?;

    // An id in the same shard that no document has.
    let unknown = Ulid(u128::from(hidden.document_id) ^ 1);
    assert_eq!(
        document_shard(&realm.config, unknown),
        Some(hidden.placement)
    );
    for user in [Some(new_user(&realm)), None] {
        let auth = caller(&realm, user);
        for node in &nodes {
            let page = list(
                node,
                realm.realm_id,
                auth.clone(),
                MetadataListOrder::Created,
            )
            .await?;
            assert_eq!((page.total_returned, page.total_estimate), (0, Some(0)));
            assert!(search(node, &realm, user).await?.is_empty());
            for path in ["datasets/hidden", "datasets/never"] {
                let found = lookup(node, realm.realm_id, auth.clone(), (group_id, path)).await;
                assert_eq!(found, Err(MetadataApiError::NotFound), "{path}");
            }
            for document_id in [hidden.document_id, unknown] {
                let found = read(node, realm.realm_id, auth.clone(), document_id).await;
                assert_eq!(found, Err(MetadataApiError::NotFound), "{document_id}");
            }
        }
    }
    realm.shutdown().await;
    Ok(())
}
