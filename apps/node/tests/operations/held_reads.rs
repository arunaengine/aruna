//! Tests that every node answers lists, paths, searches and reads by id as one node that holds
//! every document would, while the documents and their registry live on the holders only.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use aruna_core::id::NodeId;
use aruna_core::metadata::AuthToken;
use aruna_core::metadata::api::UpdateDocumentMutation;
use aruna_core::placement::cover::document_shard;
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
use aruna_ops_data::metadata::api::export_types::GetVisibleRequest;
use aruna_ops_data::metadata::api::list::ListVisibleOperation;
use aruna_ops_data::metadata::api::list_types::{
    ListVisibleRequest, ListVisibleResult, MetadataListOrder,
};
use aruna_ops_data::metadata::api::path::LookupPathOperation;
use aruna_ops_data::metadata::api::path_types::MetadataLookupRequest;
use aruna_ops_data::metadata::api::read_types::ApiQueryMode;
use aruna_ops_data::metadata::api::realm_search::search_metadata;
use aruna_ops_data::metadata::api::search_types::MetadataSearchRequest;
use aruna_ops_data::metadata::create_document::mint_local_document;
use aruna_ops_data::metadata::record_reads::DocumentRecordOperation;
use aruna_ops_data::metadata::shard_sweep::{ShardSweep, ShardSweepOperation};
use aruna_ops_identity::realm::mutate_placement::RealmPlacementMutation;
use aruna_runner::driver::{DriverContext, drive};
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
    (node, context): &Node,
    realm: &Topology,
    user: Option<UserId>,
) -> Result<BTreeSet<String>, MetadataApiError> {
    let mut found = BTreeSet::new();
    let mut cursor = None;
    loop {
        let request = MetadataSearchRequest {
            auth: caller(realm, user),
            bearer_token: user.map(|user| realm.bearer_string_for(user)),
            graph_iris: None,
            query: COMMON_WORD.to_string(),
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
        found.extend(page.hits.into_iter().map(|hit| hit.document_id));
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
                // A holder that did not hear of the create yet refuses, and nothing changes.
                if let Ok(record) = updated {
                    model.learn(record);
                }
            }
            8 if !alive.is_empty() => {
                let id = *choices.pick(&alive);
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
