//! Shares the realm test fixture with spare holder nodes and a node that holds nothing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![allow(dead_code)]

use crate::convergence;

use aruna_core::keys::generate_signing_key;
use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aruna::inbound::{IncomingFixture, initialize_incoming_fixture, initialize_net_holder};
use aruna::tasks::incoming::restore::{install_task_queues, start_task_queues};
use aruna_blob::blob::BlobHandler;
use aruna_clock::testing::poll_until;
use aruna_clock::unix_timestamp_millis;
use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::auth::REALMS_LIST_KEY;
use aruna_core::document::DocumentTarget;
use aruna_core::document::{DocumentEffect, DocumentNetEvent, DocumentSyncPublish};
use aruna_core::effects::{Effect, NetEffect, StorageEffect};
use aruna_core::events::{Event, NetEvent, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    API_STATE_KEYSPACE, AUTH_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use aruna_core::metadata::AuthToken;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::persistence::{CACHE_BYTES, SLOW_CALL};
use aruna_core::placement::resolver::{
    PlacementResolutionContext, meta_bucket_subject, strategy_for_target,
};
use aruna_core::placement::transition::{TransitionRequest, plan_transition};
use aruna_core::placement::{bucket_membership, choose_origin_bucket, resolve_shard_holders};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission, TokenClaims};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::structs::placement::record::{NodePlacementEntry, PlacementRef};
use aruna_core::structs::placement::transition::TransitionLimits;
use aruna_core::structs::storage::blob::{Backend, BackendConfig, group_permission_path};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::StructuredId;
use aruna_core::task::TaskKey;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentOperation, mint_local_document,
};
use aruna_ops_data::metadata::get_document::GetDocumentOperation;
use aruna_ops_identity::auth::check_permissions::{
    CheckPermissionsConfig, CheckPermissionsOperation,
};
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::groups::add_member::{AddUserInput, AddUserOperation};
use aruna_ops_identity::groups::create_group::{CreateGroupConfig, CreateGroupOperation};
use aruna_ops_identity::placement::expand_placement::ExpandPlacementOperation;
use aruna_ops_identity::placement::mutation::PlacementMutationOperation;
use aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation;
use aruna_ops_identity::realm::announce_presence::{
    AnnouncePresenceConfig, AnnouncePresenceOperation,
};
use aruna_ops_identity::realm::get_nodes::GetNodesOperation;
use aruna_ops_identity::realm::mutate_placement::{MutatePlacementConfig, RealmPlacementMutation};
use aruna_ops_work::notifications::placement::resolve_inbox_holder;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive, drive_retry};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::TaskHandle;
use aruna_scheduler::shutdown::Shutdown;
use aruna_storage::errors::StorageLibError;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::persistence::FjallPersistPolicy;
use aruna_storage::storage::worker::FjallStorage;
use aruna_test_harness::documents::sync_topics;
use aruna_test_harness::projection::{project_logged_events, replay_event_log};
use commonstorage::DatabaseKind;
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use ed25519_dalek::pkcs8::spki::der::pem::LineEnding;
use futures_util::future::{join_all, try_join_all};
use irokle::net::IrohRuntimeConfig;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use tempfile::TempDir;
use ulid::Ulid;

use convergence::{hang_cap, wait_for_convergence};

pub type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

/// Error of helpers whose futures run on spawned tasks or other runtimes.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

const TOPOLOGY_SHARD_COUNT: u32 = 8;
const PROJECTION_BATCH: usize = 32;

/// Two stable locations, so `distinct_locations` strategies stay satisfiable
/// and location ranking is exercised rather than degenerate.
pub const LOCATIONS: [&str; 2] = ["eu", "us"];
pub const NODE_WEIGHT: u32 = 100;

pub struct TestNode {
    /// The folder the node owns; a restart test takes it to keep the folder alive.
    pub temp_dir: Option<TempDir>,
    pub net: NetHandle,
    pub context: Arc<DriverContext>,
    pub kind: RealmNodeKind,
    /// Owner of the production net holder and task queues, when the node installed them.
    pub shutdown: Option<Shutdown>,
    /// Keeps the test inbound handler installed while the node lives.
    _incoming: Option<IncomingFixture>,
}

impl TestNode {
    pub fn node_id(&self) -> NodeId {
        self.net.node_id()
    }

    pub fn is_sync_eligible(&self) -> bool {
        self.kind.is_sync_eligible()
    }
}

pub struct Topology {
    pub realm_id: RealmId,
    /// Owner of every group this fixture seeds, and the subject of its tokens.
    pub user_id: UserId,
    pub replication_factor: u32,
    pub config: RealmConfigDocument,
    pub nodes: Vec<TestNode>,
    signing_key: SigningKey,
}

impl Topology {
    /// Spawns a meshed realm of `management` Management nodes and `users` User-kind nodes, with
    /// a default placement strategy of `replication_factor` holders.
    pub async fn spawn(
        management: usize,
        users: usize,
        replication_factor: u32,
    ) -> TestResult<Self> {
        Self::spawn_sharded(management, users, replication_factor, TOPOLOGY_SHARD_COUNT).await
    }

    /// [`Topology::spawn`] with an explicit bucket count per strategy. A
    /// transition scenario hands every bucket over one by one, so it pays for
    /// the realm's whole shard space; a smaller one exercises the same paths.
    pub async fn spawn_sharded(
        management: usize,
        users: usize,
        replication_factor: u32,
        shard_count: u32,
    ) -> TestResult<Self> {
        Self::spawn_with_sync(management, users, replication_factor, shard_count, None).await
    }

    /// [`Topology::spawn_sharded`] whose nodes run `sync` as their document-sync runtime.
    pub async fn spawn_with_sync(
        management: usize,
        users: usize,
        replication_factor: u32,
        shard_count: u32,
        sync: Option<IrohRuntimeConfig>,
    ) -> TestResult<Self> {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .try_init();

        assert!(
            management > replication_factor as usize,
            "non-holder fixture needs more sync-eligible nodes than the replication factor: \
             management={management} replication_factor={replication_factor}"
        );

        let signing_key = generate_signing_key();
        let realm_id = RealmId::from_bytes(signing_key.verifying_key().to_bytes());
        tracing::info!(
            realm_config_topic = %DocumentTarget::RealmConfig { realm_id }
                .sync_topic_id(realm_id, &PlacementRef::NIL),
            "spawned realm"
        );
        let user_id = UserId::local(Ulid::generate(), realm_id);

        // The nodes do not depend on each other until they are meshed.
        let nodes = try_join_all((0..management + users).map(|index| {
            let kind = match index < management {
                true => RealmNodeKind::Management,
                false => RealmNodeKind::User { owner: user_id },
            };
            spawn_sync_node(realm_id, kind, sync)
        }))
        .await?;
        mesh(nodes.iter().map(|node| &node.net)).await;

        try_join_all(nodes.iter().map(|node| {
            hang_cap(
                "announce realm presence",
                drive(
                    AnnouncePresenceOperation::new(AnnouncePresenceConfig {
                        realm_id,
                        node_id: node.node_id(),
                        schedule_refresh: true,
                    }),
                    node.context.as_ref(),
                ),
            )
        }))
        .await?;
        let config =
            install_realm_config(&nodes, realm_id, user_id, replication_factor, shard_count)
                .await?;

        Ok(Self {
            realm_id,
            user_id,
            replication_factor,
            config,
            nodes,
            signing_key,
        })
    }

    pub fn node(&self, index: usize) -> &TestNode {
        &self.nodes[index]
    }

    /// First User-kind node: sync-ineligible, so it holds no bucket at all.
    pub fn user_node(&self) -> &TestNode {
        self.nodes
            .iter()
            .find(|node| !node.is_sync_eligible())
            .expect("fixture was spawned with a User-kind node")
    }

    pub fn node_ids(&self) -> Vec<NodeId> {
        self.nodes.iter().map(TestNode::node_id).collect()
    }

    pub fn find(&self, node_id: NodeId) -> &TestNode {
        self.nodes
            .iter()
            .find(|node| node.node_id() == node_id)
            .expect("node id belongs to this topology")
    }

    /// Tells every node to give up early on `silent`, which the test is about to stop.
    pub async fn limit_dials(&self, silent: NodeId) {
        limit_dials(self.nodes.iter().map(|node| &node.net), silent).await;
    }

    pub fn actor(&self, node: &TestNode) -> Actor {
        Actor {
            node_id: node.node_id(),
            user_id: self.user_id,
            realm_id: self.realm_id,
        }
    }

    /// The unrestricted principal [`Topology::bearer_token`] authenticates as.
    pub fn auth_context(&self) -> AuthContext {
        AuthContext {
            user_id: self.user_id,
            realm_id: self.realm_id,
            path_restrictions: None,
            session: None,
        }
    }

    /// A bearer token for [`Topology::user_id`], signed by the realm key that the
    /// realm id is. A holder re-validates this before applying a forwarded write.
    pub fn bearer_token(&self) -> AuthToken {
        AuthToken::bearer(self.bearer_string()).expect("token is within the length bound")
    }

    /// A bearer token for another realm principal, for fixtures that need a second
    /// authorized caller.
    pub fn bearer_for(&self, user_id: UserId) -> AuthToken {
        AuthToken::bearer(self.bearer_string_for(user_id))
            .expect("token is within the length bound")
    }

    pub fn auth_for(&self, user_id: UserId) -> AuthContext {
        AuthContext {
            user_id,
            realm_id: self.realm_id,
            path_restrictions: None,
            session: None,
        }
    }

    /// Adds `user_id` to the group's `user` role, which carries WRITE on the
    /// group's metadata paths, and waits for the change to replicate.
    pub async fn grant_group_user(&self, group_id: Ulid, user_id: UserId) -> TestResult<()> {
        let bytes = read_group_auth(self.node(0), group_id)
            .await?
            .ok_or("the seeded group has an authorization document")?;
        let auth_doc: GroupAuthorizationDocument = postcard::from_bytes(&bytes)?;
        let role_ids = auth_doc
            .roles
            .iter()
            .filter_map(|(role_id, role)| (role.name == "user").then_some(*role_id))
            .collect::<HashSet<_>>();
        hang_cap(
            "grant_group_user",
            drive(
                AddUserOperation::new(AddUserInput {
                    actor: self.actor(self.node(0)),
                    group_id,
                    user_id,
                    role_ids,
                }),
                self.node(0).context.as_ref(),
            ),
        )
        .await?;
        wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
            "the group grant never reached every sync-eligible node",
            || async {
                let mut pending = 0;
                for node in self.nodes.iter().filter(|node| node.is_sync_eligible()) {
                    let visible = match read_group_auth(node, group_id).await? {
                        Some(bytes) => postcard::from_bytes::<GroupAuthorizationDocument>(&bytes)
                            .is_ok_and(|doc| {
                                doc.roles
                                    .values()
                                    .any(|role| role.assigned_users.contains(&user_id))
                            }),
                        None => false,
                    };
                    if !visible {
                        pending += 1;
                    }
                }
                Ok(pending)
            },
        )
        .await?;
        Ok(())
    }

    /// The raw signed JWT backing [`Topology::bearer_token`], for callers that pass
    /// a bearer string rather than a [`AuthToken`].
    pub fn bearer_string(&self) -> String {
        self.bearer_string_for(self.user_id)
    }

    pub fn bearer_string_for(&self, user_id: UserId) -> String {
        let now = chrono::Utc::now().timestamp().max(0) as u64;
        let claims = TokenClaims {
            sub: user_id.to_string(),
            iss: self.realm_id.to_string(),
            iat: now,
            exp: now + 600,
            jti: Ulid::generate().to_string(),
            sid: None,
            session_kind: None,
            restrictions: None,
            issuer_pubkey: None,
            delegation_signature: None,
            name: None,
            via: None,
            auth_time: None,
        };
        let key_pem = self
            .signing_key
            .to_pkcs8_pem(LineEnding::LF)
            .expect("realm key encodes");
        encode(
            &Header::new(Algorithm::EdDSA),
            &claims,
            &EncodingKey::from_ed_pem(key_pem.as_bytes()).expect("realm key is an ed25519 key"),
        )
        .expect("token signs")
    }

    /// A group owned by [`Topology::user_id`], replicated to every sync-eligible
    /// node. The holder of a forwarded write re-runs the caller's permission check
    /// against this group's authorization document, read from its own keyspace.
    pub async fn seed_group(&self) -> TestResult<Ulid> {
        let (group, _auth) = hang_cap(
            "seed_group create",
            drive(
                CreateGroupOperation::new(CreateGroupConfig {
                    actor: self.actor(self.node(0)),
                    display_name: "topology group".to_string(),
                    owner_cap: None,
                }),
                self.node(0).context.as_ref(),
            ),
        )
        .await?;

        wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
            "the seeded group never reached every sync-eligible node",
            || async {
                // Policy loading needs the group record as well as its auth document, and the
                // creator's grant may reach a node after the document itself.
                let mut pending = 0;
                for node in self.nodes.iter().filter(|node| node.is_sync_eligible()) {
                    if !self.creator_reads(node, group.group_id).await
                        || read_group_record(node, group.group_id).await?.is_none()
                    {
                        pending += 1;
                    }
                }
                Ok(pending)
            },
        )
        .await?;
        Ok(group.group_id)
    }

    /// Whether `node` already grants this realm's user READ on its data in `group_id`.
    async fn creator_reads(&self, node: &TestNode, group_id: Ulid) -> bool {
        let path = group_permission_path(self.realm_id, group_id, node.node_id());
        let check = CheckPermissionsOperation::new(CheckPermissionsConfig {
            auth_context: self.auth_context(),
            path,
            required_permission: Permission::READ,
        });
        matches!(drive(check, node.context.as_ref()).await, Ok(true))
    }

    pub async fn create_document(
        &self,
        node: &TestNode,
        group_id: Ulid,
        document_id: Ulid,
        document_path: &str,
        description: &str,
    ) -> TestResult<PlacementRef> {
        let config = CreateDocumentConfig {
            actor: self.actor(node),
            group_id,
            document_id,
            document_path: document_path.to_string(),
            public: false,
            payload: CreateDocumentPayload::Scaffold {
                name: document_path.to_string(),
                description: description.to_string(),
                date_published: "2026-01-01".to_string(),
                license: None,
            },
        };
        let created = drive_retry(
            || CreateDocumentOperation::new(config.clone()),
            node.context.as_ref(),
            &document_id.to_bytes(),
        )
        .await?;
        replay_event_log(node.context.as_ref()).await?;
        Ok(created.record.placement)
    }

    /// The bucket a create on `origin` stamps (D3): the best-ranked bucket the origin already
    /// holds, chosen on `(realm_id, group_id, path)`.
    pub fn origin_placement(
        &self,
        origin: &TestNode,
        group_id: Ulid,
        document_id: Ulid,
        document_path: &str,
    ) -> Option<PlacementRef> {
        let path = MetadataRegistryRecord::normalize_document_path(document_path);
        let target = DocumentTarget::MetadataDocumentLifecycle { document_id };
        let (strategy, _) = strategy_for_target(
            &self.config,
            &target,
            PlacementResolutionContext {
                group_id: Some(group_id),
                metadata_path: Some(path.as_str()),
            },
        )?;
        choose_origin_bucket(
            &self.config,
            strategy,
            origin.node_id(),
            &meta_bucket_subject(self.realm_id, group_id, &path),
        )
    }

    /// The first node that leads a bucket of the strategy governing `path`,
    /// so a local create there needs no forward.
    pub fn leading_node(&self, group_id: Ulid, path: &str) -> &TestNode {
        self.nodes
            .iter()
            .find(|node| {
                self.origin_placement(node, group_id, Ulid::nil(), path)
                    .is_some_and(|placement| {
                        self.holders(&placement).first() == Some(&node.node_id())
                    })
            })
            .expect("some Management node leads a bucket")
    }

    /// The nodes that hold the first job family shard. A node that starts a workflow run holds
    /// one; node keys are random, so another node may hold none.
    pub fn family_nodes(&self) -> Vec<&TestNode> {
        let strategy = (self.config.strategy(&self.config.family_strategy_id))
            .expect("the realm places job families");
        let holders = self.holders(&PlacementRef {
            strategy_id: strategy.strategy_id,
            shard: 0,
        });
        holders.into_iter().map(|node| self.find(node)).collect()
    }

    /// Rank-ordered holders of `placement`, exactly as every node derives them.
    pub fn holders(&self, placement: &PlacementRef) -> Vec<NodeId> {
        resolve_shard_holders(&self.config, placement)
    }

    pub fn is_holder(&self, node_id: NodeId, placement: &PlacementRef) -> bool {
        self.holders(placement).contains(&node_id)
    }

    /// Sync-eligible fixture nodes that hold nothing of `placement`. User-kind
    /// nodes are excluded: they hold nothing of anything by construction, so they
    /// prove nothing about a capped bucket.
    pub fn non_holder_ids(&self, placement: &PlacementRef) -> Vec<NodeId> {
        let holders = self.holders(placement);
        self.nodes
            .iter()
            .filter(|node| node.is_sync_eligible())
            .map(TestNode::node_id)
            .filter(|node_id| !holders.contains(node_id))
            .collect()
    }

    /// Proves `node_id` holds nothing of `placement` and returns the holder set.
    pub fn assert_not_holder(&self, node_id: NodeId, placement: &PlacementRef) -> Vec<NodeId> {
        let holders = self.holders(placement);
        assert!(
            holders.len() < self.sync_eligible_count(),
            "placement selected every sync-eligible node for {placement:?}; \
             non-holder coverage is void (holders={holders:?})"
        );
        assert!(
            !holders.contains(&node_id),
            "node {node_id} is a holder of {placement:?} (holders={holders:?})"
        );
        holders
    }

    pub fn assert_holder(&self, node_id: NodeId, placement: &PlacementRef) -> Vec<NodeId> {
        let holders = self.holders(placement);
        assert!(
            holders.contains(&node_id),
            "node {node_id} is not a holder of {placement:?} (holders={holders:?})"
        );
        holders
    }

    /// First sync-eligible fixture node that holds nothing of `placement`.
    pub fn non_holder(&self, placement: &PlacementRef) -> &TestNode {
        let node_id = *self
            .non_holder_ids(placement)
            .first()
            .expect("a realm above the replication factor always has a non-holder");
        self.assert_not_holder(node_id, placement);
        self.find(node_id)
    }

    /// Rank-0 holder of `placement`.
    pub fn holder(&self, placement: &PlacementRef) -> &TestNode {
        let node_id = *self
            .holders(placement)
            .first()
            .expect("placement resolves at least one holder");
        self.find(node_id)
    }

    /// Every sync-eligible node's own view of the holder set, from the config it
    /// replicated, for cross-node agreement checks.
    pub async fn holder_views(&self, placement: &PlacementRef) -> TestResult<Vec<Vec<NodeId>>> {
        let mut views = Vec::new();
        for node in self.nodes.iter().filter(|node| node.is_sync_eligible()) {
            let config = read_realm_config(node, self.realm_id).await?;
            views.push(resolve_shard_holders(&config, placement));
        }
        Ok(views)
    }

    pub fn sync_eligible_count(&self) -> usize {
        self.nodes
            .iter()
            .filter(|node| node.is_sync_eligible())
            .count()
    }

    /// Desired shard-topic membership for a bucket, as the reconciler derives it.
    pub fn members(&self, placement: &PlacementRef) -> Vec<NodeId> {
        bucket_membership(&self.config, placement, unix_timestamp_millis()).members
    }

    /// Every transition the realm has not finished yet.
    pub fn live_transitions(&self) -> Vec<Ulid> {
        self.config
            .placement_transitions
            .iter()
            .filter(|transition| !transition.is_terminal())
            .map(|transition| transition.plan.transition_id)
            .collect()
    }

    /// Every activated bucket of every strategy, in resolution order.
    pub fn holder_map(&self) -> BTreeMap<(Ulid, u32), Vec<NodeId>> {
        let mut holders = BTreeMap::new();
        for strategy in &self.config.strategies {
            for shard in 0..strategy.shard_count {
                let placement = PlacementRef {
                    strategy_id: strategy.strategy_id,
                    shard,
                };
                holders.insert(
                    (strategy.strategy_id, shard),
                    resolve_shard_holders(&self.config, &placement),
                );
            }
        }
        holders
    }

    /// Drives one placement mutation on a node, so control state reaches the
    /// other nodes through the admin-op reducer path rather than a raw write.
    pub async fn mutate(
        &mut self,
        node_index: usize,
        mutation: RealmPlacementMutation,
    ) -> TestResult<()> {
        let node = &self.nodes[node_index];
        let actor = self.actor(node);
        // Inbound replication applies concurrently on the same storage; the
        // driver re-drives a conflicted mutation itself.
        self.config = hang_cap(
            "placement mutation",
            drive(
                PlacementMutationOperation::new(
                    MutatePlacementConfig { actor, mutation },
                    None,
                    node.context
                        .as_ref()
                        .node_and_realm()
                        .map(|(node_id, _)| node_id),
                ),
                node.context.as_ref(),
            ),
        )
        .await?;
        Ok(())
    }

    /// Snapshots the current view as a new candidate map on every node.
    pub async fn publish_map(&mut self, node_index: usize) -> TestResult<u64> {
        let mut snapshot = self.config.clone();
        let epoch = snapshot.snapshot_candidate_map();
        let map = snapshot
            .candidate_map(epoch)
            .expect("the snapshot published one map")
            .clone();
        self.mutate(node_index, RealmPlacementMutation::PublishCandidateMap(map))
            .await?;
        self.await_config("candidate map replicates", move |config| {
            config.candidate_map(epoch).is_some()
        })
        .await?;
        Ok(epoch)
    }

    /// Starts a transition of `strategy_id` onto `target_epoch` and waits for
    /// every node to observe it - as the record, or as the cutover it already
    /// produced, since a zero grace releases the record with the last proof.
    pub async fn start_transition(
        &mut self,
        node_index: usize,
        strategy_id: Ulid,
        buckets: Vec<u32>,
        target_epoch: u64,
        limits: TransitionLimits,
    ) -> TestResult<Ulid> {
        let transition_id = Ulid::generate();
        let plan = plan_transition(
            &self.config,
            TransitionRequest {
                transition_id,
                strategy_id,
                buckets,
                target_map_epoch: target_epoch,
                limits,
                created_by: self.nodes[node_index].node_id(),
                created_at_ms: 1,
            },
        )?;
        let planned = plan.bucket_list();
        self.mutate(node_index, RealmPlacementMutation::StartTransition(plan))
            .await?;
        self.await_config("transition record replicates", move |config| {
            config.transition(&transition_id).is_some()
                || planned.iter().all(|bucket| {
                    config
                        .activation(&strategy_id, *bucket)
                        .is_some_and(|activation| activation.candidate_map_epoch == target_epoch)
                })
        })
        .await?;
        Ok(transition_id)
    }

    /// Runs the placement reconciler on every node until it reports clean, so
    /// barrier, pull, verify, and proof steps all get their turn.
    pub async fn run_placements(&self) -> TestResult<()> {
        let realm_id = self.realm_id;
        let nodes = &self.nodes;
        wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
            "placement reconciliation never reported clean",
            || async move {
                let pending = reconcile_nodes(nodes, realm_id)
                    .await
                    .iter()
                    .filter(|outcome| outcome.retry_scheduled)
                    .count();
                Ok(pending)
            },
        )
        .await
    }

    /// Drives one placement reconciliation pass across all live nodes.
    pub async fn reconcile_once(&self) {
        reconcile_nodes(&self.nodes, self.realm_id).await;
    }

    /// Drives the reconciler until `transition_id`'s record is released and
    /// pruned everywhere: past its grace that additionally means every
    /// departing holder's drain report has reduced.
    pub async fn await_release(&mut self, transition_id: Ulid) -> TestResult<()> {
        let realm_id = self.realm_id;
        let nodes = &self.nodes;
        wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
            "placement transition never released",
            || async move {
                reconcile_nodes(nodes, realm_id).await;
                replicate_config(nodes, realm_id).await;
                let mut pending = 0;
                for node in nodes.iter().filter(|node| node.is_sync_eligible()) {
                    let config = read_realm_config(node, realm_id).await?;
                    if config.transition(&transition_id).is_some() {
                        pending += 1;
                    }
                }
                Ok(pending)
            },
        )
        .await?;
        self.config = read_realm_config(self.node(0), self.realm_id).await?;
        Ok(())
    }

    /// Drives the reconciler until every bucket of `transition_id` has cut over
    /// on every node.
    pub async fn await_transition(&mut self, transition_id: Ulid) -> TestResult<()> {
        let realm_id = self.realm_id;
        let nodes = &self.nodes;
        let result = wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
            "placement transition never completed",
            || async move {
                let poll_started = std::time::Instant::now();
                reconcile_nodes(nodes, realm_id).await;
                let reconcile_ms = poll_started.elapsed().as_millis() as u64;
                replicate_config(nodes, realm_id).await;
                tracing::debug!(
                    reconcile_ms,
                    poll_ms = poll_started.elapsed().as_millis() as u64,
                    "transition poll timing"
                );
                // Count buckets, not nodes: the wait must see progress on every
                // cut-over, not only when the last one lands.
                let mut pending = 0;
                for node in nodes.iter().filter(|node| node.is_sync_eligible()) {
                    let config = read_realm_config(node, realm_id).await?;
                    // A record that is gone was released after cutting every bucket over.
                    if let Some(transition) = config.transition(&transition_id) {
                        // An aborted record is terminal: its incomplete buckets either advanced
                        // under a rival plan or will never move.
                        if !matches!(
                            transition.status,
                            aruna_core::structs::placement::transition::TransitionStatus::Aborted
                        ) {
                            pending += transition
                                .plan
                                .buckets
                                .iter()
                                .filter(|bucket| transition.completion(bucket.bucket).is_none())
                                .count();
                        }
                    }
                }
                Ok(pending)
            },
        )
        .await;
        if result.is_err() {
            // Timeout diagnostics: the reduced record state on node 0.
            let config = read_realm_config(self.node(0), self.realm_id).await?;
            if let Some(transition) = config.transition(&transition_id) {
                let mut stuck = String::new();
                for bucket in &transition.plan.buckets {
                    if transition.completion(bucket.bucket).is_some() {
                        continue;
                    }
                    let proofs: Vec<String> = transition
                        .proofs_for(bucket.bucket)
                        .map(|proof| {
                            format!(
                                "{}:{}",
                                &proof.holder.to_string()[..8],
                                transition.proof_valid(bucket.bucket, proof)
                            )
                        })
                        .collect();
                    let missing: Vec<String> = bucket
                        .target_holders
                        .iter()
                        .filter(|holder| {
                            !transition
                                .proofs_for(bucket.bucket)
                                .any(|proof| proof.holder == **holder)
                        })
                        .map(|holder| holder.to_string()[..8].to_string())
                        .collect();
                    let mut views: Vec<String> = Vec::new();
                    for node in &self.nodes {
                        let short = node.node_id().to_string()[..8].to_string();
                        let Ok(config) = read_realm_config(node, self.realm_id).await else {
                            views.push(format!("{short}:noconfig"));
                            continue;
                        };
                        match config.transition(&transition_id) {
                            Some(record) => {
                                // Name the reporters: a stuck bucket is one
                                // node missing one peer's barrier.
                                let fenced: Vec<String> = record
                                    .barriers
                                    .iter()
                                    .filter(|barrier| barrier.bucket == bucket.bucket)
                                    .map(|barrier| barrier.reported_by.to_string()[..8].to_string())
                                    .collect();
                                views.push(format!(
                                    "{short}:fenced={} proofs={} barriers={fenced:?}",
                                    record.barrier_established(bucket.bucket, &bucket.old_holders),
                                    record.proofs_for(bucket.bucket).count(),
                                ));
                            }
                            None => views.push(format!("{short}:norecord")),
                        }
                    }
                    stuck.push_str(&format!(
                        " bucket {}: fenced={} proofs={proofs:?} missing={missing:?} topics={views:?};",
                        bucket.bucket,
                        transition.barrier_established(bucket.bucket, &bucket.old_holders),
                    ));
                }
                return Err(format!(
                    "transition never completed: status={:?} completed={} stuck:{stuck}",
                    transition.status,
                    transition.completed.len(),
                )
                .into());
            }
        }
        result?;
        self.config = read_realm_config(self.node(0), self.realm_id).await?;
        Ok(())
    }

    /// Waits until every node's stored realm config satisfies `predicate`, then
    /// refreshes the fixture's own copy from node zero.
    pub async fn await_config<F>(&mut self, label: &str, predicate: F) -> TestResult<()>
    where
        F: Fn(&RealmConfigDocument) -> bool,
    {
        let realm_id = self.realm_id;
        let predicate = &predicate;
        let nodes = &self.nodes;
        wait_for_convergence::<_, _, Box<dyn std::error::Error>>(label, || async move {
            replicate_config(nodes, realm_id).await;
            let mut pending = 0;
            for node in nodes.iter().filter(|node| node.is_sync_eligible()) {
                if !predicate(&read_realm_config(node, realm_id).await?) {
                    pending += 1;
                }
            }
            Ok(pending)
        })
        .await?;
        self.config = read_realm_config(self.node(0), self.realm_id).await?;
        Ok(())
    }

    /// Suspends background task execution, placement timer runs and folder passes on `node_id`
    /// while keeping its network and stores active for realm config replication.
    pub async fn hold_tasks(&self, node_id: NodeId) {
        let Some(task_handle) = &self.find(node_id).context.task_handle else {
            return;
        };
        task_handle.clear_inbound_handler().await;
        let placements = TaskKey::SyncPlacements {
            realm_id: self.realm_id,
            node_id,
        };
        for running in [placements, TaskKey::ReconcileSyncedFolders] {
            let _ = task_handle.abort_running_handlers(running).await;
        }
    }

    /// Re-installs the inbound task handler on `node_id` after [`Topology::hold_tasks`].
    pub async fn resume_tasks(&self, node_id: NodeId) {
        let node = self.find(node_id);
        let Some(task_handle) = node.context.task_handle.clone() else {
            return;
        };
        let _ = install_task_queues(
            node.context.clone(),
            task_handle,
            JobsRuntime::new_paused(),
            RoCrateLimits::default(),
        )
        .await;
    }

    /// [`Topology::await_config`] that also runs the placement reconciler on every
    /// node each round, so barrier, proof and drain steps make progress.
    pub async fn await_reconciled<F>(&mut self, label: &str, predicate: F) -> TestResult<()>
    where
        F: Fn(&RealmConfigDocument) -> bool,
    {
        self.await_reconciled_impl(label, None, predicate).await
    }

    /// [`Topology::await_reconciled`] while skipping placement reconciliation on `skip`.
    pub async fn await_reconciled_except<F>(
        &mut self,
        label: &str,
        skip: NodeId,
        predicate: F,
    ) -> TestResult<()>
    where
        F: Fn(&RealmConfigDocument) -> bool,
    {
        self.await_reconciled_impl(label, Some(skip), predicate)
            .await
    }

    async fn await_reconciled_impl<F>(
        &mut self,
        label: &str,
        skip: Option<NodeId>,
        predicate: F,
    ) -> TestResult<()>
    where
        F: Fn(&RealmConfigDocument) -> bool,
    {
        let realm_id = self.realm_id;
        let predicate = &predicate;
        let nodes = &self.nodes;
        wait_for_convergence::<_, _, Box<dyn std::error::Error>>(label, || async move {
            reconcile_nodes_except(nodes, realm_id, skip).await;
            replicate_config(nodes, realm_id).await;
            let mut pending = 0;
            for node in nodes.iter().filter(|node| node.is_sync_eligible()) {
                if !predicate(&read_realm_config(node, realm_id).await?) {
                    pending += 1;
                }
            }
            Ok(pending)
        })
        .await?;
        self.config = read_realm_config(self.node(0), self.realm_id).await?;
        Ok(())
    }

    /// Spawns, meshes, announces, and registers one more node, then runs the production
    /// onboarding expansion: it publishes a map naming the joiner and starts a transition for
    /// every bucket that only grows.
    pub async fn spawn_late_node(&mut self, kind: RealmNodeKind) -> TestResult<NodeId> {
        let node = spawn_node(self.realm_id, kind.clone()).await?;
        let node_id = node.node_id();
        for existing in &self.nodes {
            existing.net.add_peer_addr(node.net.endpoint_addr()).await;
            node.net.add_peer_addr(existing.net.endpoint_addr()).await;
        }
        hang_cap(
            "announce late realm presence",
            drive(
                AnnouncePresenceOperation::new(AnnouncePresenceConfig {
                    realm_id: self.realm_id,
                    node_id,
                    schedule_refresh: true,
                }),
                node.context.as_ref(),
            ),
        )
        .await?;
        self.nodes.push(node);

        let mut config = self.config.clone();
        config.ensure_node(node_id, kind.clone());
        if kind.is_sync_eligible() {
            config.placement_map.push(NodePlacementEntry {
                node_id,
                location: LOCATIONS[self.nodes.len() % LOCATIONS.len()].to_string(),
                weight: NODE_WEIGHT,
                full: false,
                draining: false,
                labels: BTreeMap::new(),
            });
        }
        self.apply_config(config).await?;
        // Production onboarding admits the joiner to the shared realm topics
        // (`bootstrap_onboarding_finalize`).
        let shared_topic = DocumentTarget::RealmConfig {
            realm_id: self.realm_id,
        }
        .sync_topic_id(self.realm_id, &PlacementRef::NIL);
        self.nodes[0]
            .net
            .ensure_sync_topics(&[shared_topic], vec![node_id])
            .await?;
        self.nodes[0]
            .net
            .allow_topic_peers(&[shared_topic], vec![node_id])
            .await?;

        // The joiner runs the startup hook and joins the realm-config topic, as
        // a freshly started node does; without it no admin event reaches it.
        let node = self.find(node_id);
        aruna_runner::driver::drive(
            aruna_ops_identity::shard::restore::RestoreTopicsOperation::new(node_id, self.realm_id),
            &node.context,
        )
        .await
        .expect("shard topics restore");
        let topic = DocumentTarget::RealmConfig {
            realm_id: self.realm_id,
        }
        .sync_topic_id(self.realm_id, &PlacementRef::NIL);
        let _ = sync_topics(node.context.as_ref(), vec![topic], Vec::new()).await;

        let actor = self.actor(self.node(0));
        let started = hang_cap(
            "onboarding expansion",
            drive(
                ExpandPlacementOperation::new(&actor),
                self.nodes[0].context.as_ref(),
            ),
        )
        .await?;
        self.await_config("expansion transitions replicate", |config| {
            started
                .iter()
                .all(|transition_id| config.transition(transition_id).is_some())
        })
        .await?;
        for transition_id in &started {
            let transition = self
                .config
                .transition(transition_id)
                .expect("the started transition replicated");
            for bucket in &transition.plan.buckets {
                assert!(
                    bucket
                        .old_holders
                        .iter()
                        .all(|holder| bucket.target_holders.contains(holder)),
                    "onboarding issued a transition that moves a bucket off a holder"
                );
            }
        }
        Ok(node_id)
    }

    /// Reinstalls a mutated realm config on every node, as an admin change would.
    pub async fn apply_config(&mut self, config: RealmConfigDocument) -> TestResult<()> {
        for node in &self.nodes {
            let actor = Actor {
                node_id: node.node_id(),
                user_id: self.user_id,
                realm_id: self.realm_id,
            };
            write(
                node,
                REALM_CONFIG_KEYSPACE,
                self.realm_id.as_bytes().to_vec(),
                config.to_bytes(&actor)?,
            )
            .await?;
            node.net.refresh_document_peers(&config).await?;
        }
        self.config = config;
        Ok(())
    }

    pub async fn shutdown(self) {
        join_all(self.nodes.iter().filter_map(|node| {
            node.context
                .task_handle
                .as_ref()
                .map(|handle| handle.shutdown(std::time::Duration::ZERO))
        }))
        .await;
        join_all(self.nodes.into_iter().map(|node| async move {
            hang_cap("node shutdown", node.net.shutdown()).await;
        }))
        .await;
    }
}

pub async fn spawn_node(realm_id: RealmId, kind: RealmNodeKind) -> TestResult<TestNode> {
    spawn_sync_node(realm_id, kind, None).await
}

/// [`spawn_node`] with `sync` as the node's document-sync runtime, the default when `None`.
pub async fn spawn_sync_node(
    realm_id: RealmId,
    kind: RealmNodeKind,
    sync: Option<IrohRuntimeConfig>,
) -> TestResult<TestNode> {
    let temp_dir = tempfile::tempdir()?;
    let storage = FjallStorage::open_test(temp_dir.path().to_str().ok_or("invalid temp path")?)?;
    let net = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("valid bind addr"),
            realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            document_sync_runtime: sync,
            ..NetConfig::default()
        },
        storage.clone(),
    )
    .await?;
    let task_handle = TaskHandle::new();
    let blob_root = temp_dir.path().join("blobstore");
    std::fs::create_dir_all(&blob_root)?;
    let blob_handle = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::FileSystem,
            root: blob_root.to_string_lossy().to_string(),
            service_config: std::collections::HashMap::new(),
            bucket_prefix: Some("aruna_".to_string()),
            max_bucket_size: Some(100_000),
            multipart_bucket: Some("uploaded-parts".to_string()),
            timeouts: Default::default(),
        },
        storage.clone(),
        net.clone(),
    )
    .await?;
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        temp_dir.path().join("metadata"),
        net.node_id(),
        Some(net.document_sync_node()),
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )?;
    storage.install_metadata_indexes(temp_dir.path().join("metadata"));

    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: Some(net.clone()),
        blob_handle: Some(blob_handle),
        graph_handle: Some(graph_handle),
        task_handle: Some(task_handle.clone()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });

    let incoming = initialize_incoming_fixture(context.clone());
    let shutdown = aruna_scheduler::shutdown::Shutdown::new();
    start_task_queues(
        context.clone(),
        task_handle,
        aruna_runner::jobs::runtime::JobsRuntime::new_paused(),
        &shutdown,
    )
    .await;

    Ok(TestNode {
        temp_dir: Some(temp_dir),
        net,
        context,
        kind,
        shutdown: None,
        _incoming: incoming,
    })
}

/// Adds the address of every net to every other net, so the nodes need no discovery.
pub async fn mesh<'a>(nets: impl IntoIterator<Item = &'a NetHandle>) {
    let nets: Vec<&NetHandle> = nets.into_iter().collect();
    for left in 0..nets.len() {
        for right in (left + 1)..nets.len() {
            nets[left].add_peer_addr(nets[right].endpoint_addr()).await;
            nets[right].add_peer_addr(nets[left].endpoint_addr()).await;
        }
    }
}

async fn install_realm_config(
    nodes: &[TestNode],
    realm_id: RealmId,
    user_id: UserId,
    replication_factor: u32,
    shard_count: u32,
) -> TestResult<RealmConfigDocument> {
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), replication_factor);
    config.seed_default_placement();
    for strategy in &mut config.strategies {
        strategy.shard_count = shard_count;
    }
    let mut band = 0u32;
    for (index, node) in nodes.iter().enumerate() {
        let node_id = node.node_id();
        config.ensure_node(node_id, node.kind.clone());
        if !node.is_sync_eligible() {
            continue;
        }
        config.placement_map.push(NodePlacementEntry {
            node_id,
            location: LOCATIONS[index % LOCATIONS.len()].to_string(),
            weight: NODE_WEIGHT,
            full: false,
            draining: false,
            labels: BTreeMap::new(),
        });
        // Every sync-eligible node gets its onboarding band; the band's first
        // handle carries its immutable JobControl binding.
        config.seed_job_control(node_id, band);
        band += 1;
    }

    // Freeze the assembled view as epoch 1 and activate it: holder resolution is
    // pinned to a published map, exactly as a bootstrapped realm is.
    config.snapshot_candidate_map();

    let realm_auth = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let trusted = HashSet::from([realm_id]);
    for node in nodes {
        let actor = Actor {
            node_id: node.node_id(),
            user_id,
            realm_id,
        };
        write(
            node,
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            config.to_bytes(&actor)?,
        )
        .await?;
        // The realm authorization document a permission check reads first, and the
        // trusted-realm list a forwarded caller's bearer token validates against.
        write(
            node,
            AUTH_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            realm_auth.to_bytes(&actor)?,
        )
        .await?;
        write(
            node,
            API_STATE_KEYSPACE,
            REALMS_LIST_KEY.to_vec(),
            postcard::to_allocvec(&trusted)?,
        )
        .await?;
        node.net.refresh_document_peers(&config).await?;
    }

    // Admin operations ride the shared realm-config topic, which needs a genesis before
    // anything can publish onto it.
    seed_config_topic(nodes, realm_id, &config).await?;

    // Activations must be reducer-owned to advance: a literal seed is only the bootstrap value.
    let strategy_ids: Vec<Ulid> = config
        .strategies
        .iter()
        .map(|strategy| strategy.strategy_id)
        .collect();
    for strategy_id in strategy_ids {
        hang_cap(
            "initialize activations",
            drive(
                PlacementMutationOperation::new(
                    MutatePlacementConfig {
                        actor: Actor {
                            node_id: nodes[0].node_id(),
                            user_id,
                            realm_id,
                        },
                        mutation: RealmPlacementMutation::InitializeActivations {
                            strategy_id,
                            candidate_map_epoch: 1,
                        },
                    },
                    None,
                    nodes[0]
                        .context
                        .as_ref()
                        .node_and_realm()
                        .map(|(node_id, _)| node_id),
                ),
                nodes[0].context.as_ref(),
            ),
        )
        .await?;
    }
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "activation initialization never replicated",
        || async {
            replicate_config(nodes, realm_id).await;
            let mut pending = 0;
            for node in nodes.iter().filter(|node| node.is_sync_eligible()) {
                let stored = read_realm_config(node, realm_id).await?;
                if stored.placement_activations.len() != config.placement_activations.len() {
                    pending += 1;
                }
            }
            Ok(pending)
        },
    )
    .await?;

    // The startup hook, exactly as the binary runs it after loading the config: it joins the
    // shared realm topics and reconciles the held shard topics.
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "shard placement reconciliation never reported clean",
        || async {
            join_all(nodes.iter().map(|node| {
                aruna_runner::driver::drive(
                    aruna_ops_identity::shard::restore::RestoreTopicsOperation::new(
                        node.node_id(),
                        realm_id,
                    ),
                    &node.context,
                )
            }))
            .await;
            let outcomes = join_all(nodes.iter().map(|node| {
                async move { aruna_runner::driver::drive(aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation::new(realm_id, node.node_id(), true), &node.context).await.unwrap_or_else(|_| aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome::storage_failure()) }
            }))
            .await;
            let pending = outcomes
                .iter()
                .filter(|outcome| outcome.retry_scheduled)
                .count();
            Ok(pending)
        },
    )
    .await?;
    Ok(config)
}

/// Creates the realm-config sync topic and joins every node to it.
async fn seed_config_topic(
    nodes: &[TestNode],
    realm_id: RealmId,
    config: &RealmConfigDocument,
) -> TestResult<()> {
    // A User-kind node seeds when the fixture has one: it never submits an admin operation, so
    // the genesis it publishes cannot collide with a later event from the same actor log.
    let seeder = nodes
        .iter()
        .find(|node| !node.is_sync_eligible())
        .or_else(|| nodes.last())
        .ok_or("topology has no nodes")?;
    let target = DocumentTarget::RealmConfig { realm_id };
    let placement =
        aruna_core::placement::target_placement_ref(config, &target, Default::default());
    let topic = target.sync_topic_id(realm_id, &placement);
    let actor = Actor {
        node_id: seeder.node_id(),
        user_id: aruna_core::user::id::UserId::nil(realm_id),
        realm_id,
    };
    let mut reducer_state = AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id });
    let event = reducer_state.apply_operation(
        &actor,
        AdminDocumentOperation::NodePlacementSet {
            entry: config
                .placement_map
                .first()
                .ok_or("realm config has no placement entry")?
                .clone(),
        },
        ulid::Ulid::generate(),
    )?;
    // Persist the state the seed event advanced, or the seeder's next mutation
    // would reuse origin sequence one and fork its own actor log.
    let (key_space, key, value) = aruna_core::storage_entries::reducer_state_entry(&reducer_state)?;
    write(seeder, key_space, key.to_vec(), value.to_vec()).await?;
    match seeder
        .net
        .send_effect(Effect::Net(NetEffect::DocumentSync(
            DocumentEffect::PublishDocuments {
                documents: vec![DocumentSyncPublish::AdminOperation {
                    target: target.clone(),
                    event: Box::new(event),
                    placement,
                    allow_genesis: true,
                    origin_signature: None,
                }],
                peers: Vec::new(),
                expected: Vec::new(),
                rows: Vec::new(),
            },
        )))
        .await
    {
        Event::Net(NetEvent::DocumentSync(DocumentNetEvent::DocumentsPublished { .. })) => {}
        other => return Err(format!("unexpected config topic seed publish: {other:?}").into()),
    }
    for node in nodes {
        if node.node_id() == seeder.node_id() || !node.is_sync_eligible() {
            continue;
        }
        join_topic(node, topic).await?;
    }
    Ok(())
}

/// Pulls `topic` from the peers of `node`. The nodes exchange a new topic on their own as well,
/// which can end one pull early, so the node asks again as it does in production.
pub async fn join_topic(node: &TestNode, topic: irokle::TopicId) -> TestResult<()> {
    let label = format!("node {} never got the topic {topic}", node.net.node_id());
    wait_for_convergence(&label, || async {
        let pulled = sync_topics(node.context.as_ref(), vec![topic], Vec::new()).await;
        Ok(usize::from(pulled.is_err()))
    })
    .await
}

/// Runs one reconcile pass on every node concurrently, as the other reconcile
/// waits here do. A pass makes seconds-long network calls, so driving the nodes
/// in sequence lets a single poll outlast the deadlock cap on its own.
async fn reconcile_nodes(
    nodes: &[TestNode],
    realm_id: RealmId,
) -> Vec<aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome> {
    reconcile_nodes_except(nodes, realm_id, None).await
}

async fn reconcile_nodes_except(
    nodes: &[TestNode],
    realm_id: RealmId,
    skip: Option<NodeId>,
) -> Vec<aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome> {
    join_all(
        nodes
            .iter()
            .filter(|node| skip != Some(node.node_id()))
            .map(|node| {
                let span = tracing::info_span!(
                    "node_pass",
                    node = %&node.node_id().to_string()[..8]
                );
                async move {
                    let started = std::time::Instant::now();
                    let outcome = tracing::Instrument::instrument(
                async { aruna_runner::driver::drive(aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation::new(realm_id, node.node_id(), true), &node.context).await.unwrap_or_else(|_| aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome::storage_failure()) },
                span,
            )
            .await;
                    tracing::debug!(
                        node = %&node.node_id().to_string()[..8],
                        duration_ms = started.elapsed().as_millis() as u64,
                        "reconcile pass timing"
                    );
                    outcome
                }
            }),
    )
    .await
}

/// Flushes every node's document-sync outbox and pulls the realm-config topic,
/// so an admin event converges on the next poll instead of waiting out the
/// drain timer and a gossip round.
pub async fn replicate_config(nodes: &[TestNode], realm_id: RealmId) {
    // Concurrent for the same reason the reconcile pass is: both loops make
    // seconds-long network calls per node, and they share one poll's budget.
    join_all(nodes.iter().map(|node| {
        let span = tracing::info_span!(
            "node_drain",
            node = %&node.node_id().to_string()[..8]
        );
        tracing::Instrument::instrument(
            aruna::tasks::incoming::outbox::drive_sync_drain(node.context.clone()),
            span,
        )
    }))
    .await;
    let topic =
        DocumentTarget::RealmConfig { realm_id }.sync_topic_id(realm_id, &PlacementRef::NIL);
    // Pull from the running fixture nodes only: a stopped realm node would hold every poll
    // for the full peer sync timeout, while the reconciler under test still dials it.
    let eligible = nodes.iter().filter(|node| node.is_sync_eligible());
    let peers: &Vec<NodeId> = &eligible.clone().map(TestNode::node_id).collect();
    join_all(eligible.map(|node| async move {
        let context = node.context.as_ref();
        let synced = sync_topics(context, vec![topic], peers.clone()).await;
        // A node wakes its placement pass after each config it applies, and nothing else will.
        if !synced.is_ok_and(|done| done.applied() == 0) {
            let wake = ReconcilePlacementsOperation::new(realm_id, node.node_id(), false);
            let _ = drive(wake, context).await;
        }
    }))
    .await;
}

pub async fn write(
    node: &TestNode,
    key_space: &'static str,
    key: Vec<u8>,
    value: Vec<u8>,
) -> TestResult<()> {
    match node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Write {
            key_space,
            key: key.into(),
            value: value.into(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => Ok(()),
        other => Err(format!("unexpected write event in `{key_space}`: {other:?}").into()),
    }
}

pub async fn read_group_auth(node: &TestNode, group_id: Ulid) -> TestResult<Option<Vec<u8>>> {
    match node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: AUTH_KEYSPACE,
            key: group_id.to_bytes().into(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            Ok(value.map(|bytes| bytes.to_vec()))
        }
        other => Err(format!("unexpected group auth read event: {other:?}").into()),
    }
}

/// The realm authorization row, which shares AUTH_KEYSPACE with the group rows
/// but keys by realm id.
pub async fn read_realm_auth(node: &TestNode, realm_id: RealmId) -> TestResult<Option<Vec<u8>>> {
    match node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: AUTH_KEYSPACE,
            key: realm_id.as_bytes().to_vec().into(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            Ok(value.map(|bytes| bytes.to_vec()))
        }
        other => Err(format!("unexpected realm auth read event: {other:?}").into()),
    }
}

pub async fn read_group_record(node: &TestNode, group_id: Ulid) -> TestResult<Option<Vec<u8>>> {
    match node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: GROUP_KEYSPACE,
            key: group_id.to_bytes().into(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            Ok(value.map(|bytes| bytes.to_vec()))
        }
        other => Err(format!("unexpected group record read event: {other:?}").into()),
    }
}

/// Stores `config` as the realm config row of one node, encoded as that node with
/// the nil user, and points its document sync at the configured peers.
pub async fn store_realm_config(
    net: &NetHandle,
    context: &DriverContext,
    realm_id: RealmId,
    config: &RealmConfigDocument,
) -> Result<(), String> {
    let actor = Actor {
        node_id: net.node_id(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let bytes = config
        .to_bytes(&actor)
        .map_err(|error| format!("realm config encoding failed: {error}"))?;
    match context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: (*realm_id.as_bytes()).into(),
            value: bytes.into(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => return Err(format!("unexpected realm config write event: {other:?}")),
    }
    net.refresh_document_peers(config)
        .await
        .map_err(|error| format!("document peer refresh failed: {error}"))?;
    Ok(())
}

pub async fn read_realm_config(
    node: &TestNode,
    realm_id: RealmId,
) -> TestResult<RealmConfigDocument> {
    match node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: REALM_CONFIG_KEYSPACE,
            key: (*realm_id.as_bytes()).into(),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(value), ..
        }) => Ok(RealmConfigDocument::from_bytes(&value)?),
        Event::Storage(StorageEvent::ReadResult { value: None, .. }) => {
            Err("realm config missing on fixture node".into())
        }
        other => Err(format!("unexpected realm config read event: {other:?}").into()),
    }
}

/// Polls `predicate` until it holds, resilient to a slow-but-converging run via
/// the shared lost-progress wait rather than a fixed wall-clock budget.
pub async fn wait_until<F, Fut>(label: &str, node_id: NodeId, predicate: F) -> TestResult<()>
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    let context = format!("{label} did not converge on node {node_id}");
    wait_for_convergence(&context, || async { Ok(usize::from(!predicate().await)) }).await
}

/// Turns on span logs for the load tests and the measure example when `RUST_LOG` is set.
pub fn init_logging() {
    if std::env::var("RUST_LOG").is_ok() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
            .try_init();
    }
}

pub fn make_runtime() -> Result<tokio::runtime::Runtime, BoxError> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?)
}

/// Spawns `count` meshed management nodes with production storage pools, waits until
/// every node sees all of them, then installs the default realm config on each.
pub async fn build_realm_nodes(
    realm_id: &RealmId,
    count: usize,
) -> Result<Vec<TestNode>, BoxError> {
    let spawned = (0..count).map(|_| spawn_load_node(*realm_id, false));
    let nodes = try_join_all(spawned).await?;
    mesh(nodes.iter().map(|node| &node.net)).await;
    announce_nodes(&nodes, realm_id).await?;
    install_default_config(&nodes, realm_id).await?;
    Ok(nodes)
}

/// A load node in its own temporary folder.
pub async fn spawn_load_node(realm_id: RealmId, hold_shutdown: bool) -> Result<TestNode, BoxError> {
    let temp_dir = tempfile::tempdir()?;
    let dir = temp_dir.path().to_path_buf();
    let mut node = spawn_node_with(realm_id, None, dir, hold_shutdown).await?;
    node.temp_dir = Some(temp_dir);
    Ok(node)
}

/// The persist mode of load nodes: `ARUNA_FJALL_PERSIST_MODE`, or the default.
pub fn load_policy() -> FjallPersistPolicy {
    let mode = std::env::var("ARUNA_FJALL_PERSIST_MODE").unwrap_or_default();
    mode.parse().unwrap_or_default()
}

/// The address load nodes listen on: `ARUNA_ADDRESS` when they run on several machines, or a free
/// port of this machine.
fn load_address() -> SocketAddr {
    let address = std::env::var("ARUNA_ADDRESS");
    let address = address.as_deref().unwrap_or("127.0.0.1:0");
    address
        .parse()
        .expect("ARUNA_ADDRESS is an address and a port")
}

/// The database of load nodes and of the storage and restart tests: `ARUNA_DATABASE`, or the
/// default. A wrong name fails, so no run measures another database than the one it names.
pub fn load_database() -> DatabaseKind {
    std::env::var("ARUNA_DATABASE").map_or_else(
        |_| DatabaseKind::default(),
        |name| name.parse().expect("ARUNA_DATABASE names a database"),
    )
}

/// Opens the store at `path` on the database of [`load_database`].
pub fn open_store(
    path: &str,
    policy: FjallPersistPolicy,
) -> Result<StorageHandle, StorageLibError> {
    FjallStorage::open_database(load_database(), path, policy, CACHE_BYTES, SLOW_CALL)
}

/// A management node on `dir` with production storage pools, a metadata store and running
/// task queues; a fixed `secret_key` lets a restart keep the node id. With `hold_shutdown`
/// the node installs the production net holder under a `Shutdown` it keeps for draining.
pub async fn spawn_node_with(
    realm_id: RealmId,
    secret_key: Option<iroh::SecretKey>,
    dir: PathBuf,
    hold_shutdown: bool,
) -> Result<TestNode, BoxError> {
    let fjall_dir = dir.join("fjall");
    std::fs::create_dir_all(&fjall_dir)?;
    let policy = load_policy();
    let storage = open_store(fjall_dir.to_str().ok_or("invalid storage path")?, policy)?;
    let net = NetHandle::new(
        NetConfig {
            bind_addr: load_address(),
            fjall_persist_policy: policy,
            secret_key,
            realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage.clone(),
    )
    .await?;
    let task_handle = TaskHandle::new();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        dir.join("metadata"),
        net.node_id(),
        Some(net.document_sync_node()),
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default()
            .with_sync_all(policy == FjallPersistPolicy::SyncAll),
    )?;
    storage.install_metadata_indexes(dir.join("metadata"));

    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: Some(net.clone()),
        blob_handle: None,
        graph_handle: Some(graph_handle),
        task_handle: Some(task_handle.clone()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });

    let shutdown = Shutdown::new();
    let incoming = if hold_shutdown {
        let limits = RoCrateLimits::default();
        initialize_net_holder(
            context.clone(),
            limits,
            Default::default(),
            JobsRuntime::new(),
            &shutdown,
        );
        None
    } else {
        initialize_incoming_fixture(context.clone())
    };
    start_task_queues(context.clone(), task_handle, JobsRuntime::new(), &shutdown).await;

    Ok(TestNode {
        temp_dir: None,
        net,
        context,
        kind: RealmNodeKind::Management,
        shutdown: hold_shutdown.then_some(shutdown),
        _incoming: incoming,
    })
}

/// Restarts a node on its kept folder and key, retrying while the old storage lock is released.
pub async fn respawn_with_retry(
    realm_id: RealmId,
    secret_key: iroh::SecretKey,
    dir: &Path,
    hold_shutdown: bool,
) -> Result<TestNode, BoxError> {
    let mut last = String::new();
    let spawned = poll_until(Duration::from_secs(20), async || {
        let spawned = spawn_node_with(
            realm_id,
            Some(secret_key.clone()),
            dir.to_path_buf(),
            hold_shutdown,
        );
        match spawned.await {
            Ok(node) => Some(node),
            Err(error) => {
                last = error.to_string();
                None
            }
        }
    })
    .await;
    spawned.ok_or_else(|| format!("respawn failed after retries: {last}").into())
}

/// Installs the default realm config with every node as a management node, then repeats
/// the restore and placement passes of a realm-config apply until none reschedules.
pub async fn install_replica_config(
    nodes: &[TestNode],
    realm_id: &RealmId,
) -> Result<RealmConfigDocument, String> {
    let mut config = RealmConfigDocument::default_for_realm(*realm_id, Vec::new());
    config.seed_default_placement();
    for node in nodes {
        config.ensure_node(node.net.node_id(), RealmNodeKind::Management);
    }

    for node in nodes {
        store_realm_config(&node.net, &node.context, *realm_id, &config).await?;
    }

    settle_replicas(nodes, *realm_id).await;

    Ok(config)
}

/// Repeats the restore and placement passes of a realm-config apply until no node asks for one
/// more. All nodes run each pass at the same time, as the nodes of a realm do.
pub async fn settle_replicas(nodes: &[TestNode], realm_id: RealmId) {
    for _ in 0..5 {
        let restored = join_all(nodes.iter().map(|node| {
            let restore = aruna_ops_identity::shard::restore::RestoreTopicsOperation::new(
                node.net.node_id(),
                realm_id,
            );
            drive(restore, node.context.as_ref())
        }));
        for restored in restored.await {
            restored.expect("shard topics restore");
        }
        let passes = reconcile_nodes(nodes, realm_id).await;
        if !passes.iter().any(|pass| pass.retry_scheduled) {
            break;
        }
    }
}

/// Installs the default realm config with every node as a management node in its own job
/// control band, then runs the shard placement step a realm-config apply runs.
pub async fn install_default_config(
    nodes: &[TestNode],
    realm_id: &RealmId,
) -> Result<RealmConfigDocument, String> {
    let mut config = RealmConfigDocument::default_for_realm(*realm_id, Vec::new());
    config.seed_default_placement();
    for (band, node) in nodes.iter().enumerate() {
        config.ensure_node(node.net.node_id(), RealmNodeKind::Management);
        config.seed_job_control(node.net.node_id(), band as u32);
    }
    for node in nodes {
        store_realm_config(&node.net, &node.context, *realm_id, &config).await?;
    }
    for node in nodes {
        aruna_runner::driver::drive(aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation::new(*realm_id, node.net.node_id(), true), &node.context).await.unwrap_or_else(|_| aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome::storage_failure());
    }
    Ok(config)
}

/// Announces every node's presence, then waits until each node sees all of them.
pub async fn announce_nodes(nodes: &[TestNode], realm_id: &RealmId) -> Result<(), String> {
    for node in nodes {
        let announce = AnnouncePresenceOperation::new(AnnouncePresenceConfig {
            realm_id: *realm_id,
            node_id: node.net.node_id(),
            schedule_refresh: true,
        });
        drive(announce, node.context.as_ref())
            .await
            .map_err(|error| format!("announce failed: {error:?}"))?;
    }
    wait_node_convergence(nodes, realm_id).await
}

pub async fn wait_node_convergence(nodes: &[TestNode], realm_id: &RealmId) -> Result<(), String> {
    let expected: HashSet<_> = nodes.iter().map(|node| node.net.node_id()).collect();
    wait_for_convergence("realm nodes did not converge", || async {
        let mut pending = 0;
        for node in nodes {
            match drive(GetNodesOperation::new(*realm_id), node.context.as_ref()).await {
                Ok(realm_nodes) if realm_nodes == expected => {}
                _ => pending += 1,
            }
        }
        Ok(pending)
    })
    .await
}

/// Stops one node as a restart does: drains its held shutdown owner, removes its inbound
/// handler, stops its task queues and its net. The caller still holds the storage.
pub async fn stop_node(node: &TestNode) {
    if let Some(shutdown) = &node.shutdown {
        let _ = shutdown.drain(convergence::NO_PROGRESS_TIMEOUT).await;
    }
    node.net.clear_inbound_handler();
    if let Some(task_handle) = &node.context.task_handle {
        let _ = task_handle.shutdown(convergence::NO_PROGRESS_TIMEOUT).await;
    }
    node.net.shutdown().await;
}

/// How long a node dials one that the test stopped. It never answers, so a short limit changes no
/// result, whatever the speed of the machine.
const SILENT_DIAL: Duration = Duration::from_millis(100);

/// Tells every net to give up early on `silent`, which the test is about to stop.
pub async fn limit_dials<'a>(nets: impl IntoIterator<Item = &'a NetHandle>, silent: NodeId) {
    for net in nets {
        net.limit_dials(silent, SILENT_DIAL).await;
    }
}

/// Drains a held shutdown owner and the task queues first, then stops the net.
pub async fn shutdown_nodes(nodes: Vec<TestNode>) {
    for node in nodes {
        if let Some(shutdown) = &node.shutdown {
            let _ = shutdown.drain(convergence::NO_PROGRESS_TIMEOUT).await;
            if let Some(task_handle) = &node.context.task_handle {
                let _ = task_handle.shutdown(convergence::NO_PROGRESS_TIMEOUT).await;
            }
        }
        node.net.shutdown().await;
    }
}

pub fn node_targets(nodes: &[TestNode]) -> Vec<(NodeId, Arc<DriverContext>)> {
    nodes
        .iter()
        .map(|node| (node.net.node_id(), node.context.clone()))
        .collect()
}

/// Builds the payload of one created document from its label, writer, index and id.
pub type PayloadFn = fn(&str, usize, usize, Ulid) -> CreateDocumentPayload;

/// What every writer of one run shares: realm, group, label, pacing and payload.
#[derive(Clone)]
pub struct WriterSettings {
    pub realm_id: RealmId,
    pub group_id: GroupId,
    pub label: String,
    /// With a period, one create starts per period.
    pub period: Option<Duration>,
    pub payload: PayloadFn,
}

/// Runs `writers` writer tasks with `per_writer` creates each and returns every document.
pub async fn run_writers(
    settings: &WriterSettings,
    writers: usize,
    per_writer: usize,
    targets: &[(NodeId, Arc<DriverContext>)],
) -> Result<Vec<(GroupId, Ulid, Instant)>, BoxError> {
    let mut handles = Vec::with_capacity(writers);
    for writer in 0..writers {
        let targets = targets.to_vec();
        let settings = settings.clone();
        handles.push(tokio::spawn(async move {
            run_writer(&settings, writer, per_writer, targets).await
        }));
    }
    let mut created = Vec::with_capacity(writers * per_writer);
    for handle in handles {
        created.extend(handle.await??);
    }
    Ok(created)
}

/// Creates `count` documents round robin over `targets` with the given payloads and projects
/// them in batches as the API create path does.
pub async fn run_writer(
    settings: &WriterSettings,
    writer: usize,
    count: usize,
    targets: Vec<(NodeId, Arc<DriverContext>)>,
) -> Result<Vec<(GroupId, Ulid, Instant)>, BoxError> {
    let WriterSettings {
        realm_id,
        group_id,
        ref label,
        period,
        payload,
    } = *settings;
    let mut batches: Vec<Vec<(Ulid, Ulid)>> = targets.iter().map(|_| Vec::new()).collect();
    let mut pending = 0usize;
    let mut created = Vec::with_capacity(count);
    let mut ticker = period.map(tokio::time::interval);
    let config = drive(GetConfigOperation::new(realm_id), targets[0].1.as_ref())
        .await
        .map_err(|error| format!("realm config load failed: {error:?}"))?;

    for index in 0..count {
        if let Some(ticker) = ticker.as_mut() {
            ticker.tick().await;
        }
        let slot = (writer + index) % targets.len();
        let (node_id, context) = &targets[slot];
        let document_path = format!("datasets/bench-{label}-{writer}-{index}");
        let actor = Actor {
            node_id: *node_id,
            user_id: UserId::local(Ulid::generate(), realm_id),
            realm_id,
        };
        let document_id = mint_local_document(
            &config,
            &actor,
            group_id,
            &document_path,
            &mut aruna_core::id_mint::IdMint::new(rand::random()),
            aruna_core::time::unix_timestamp_millis(),
        )
        .map_err(|error| format!("mint failed writer={writer} index={index}: {error:?}"))?
        .as_ulid();
        let payload = payload(label, writer, index, document_id);
        let result = drive(
            CreateDocumentOperation::new_generated_id(CreateDocumentConfig {
                actor,
                group_id,
                document_id,
                document_path,
                public: true,
                payload,
            }),
            context.as_ref(),
        )
        .await
        .map_err(|error| format!("create failed writer={writer} index={index}: {error:?}"))?;

        batches[slot].push((result.record.document_id, result.record.last_event_id));
        created.push((group_id, result.record.document_id, Instant::now()));
        pending += 1;
        if pending >= PROJECTION_BATCH {
            flush_projection_batches(&targets, &mut batches).await?;
            pending = 0;
        }
    }
    flush_projection_batches(&targets, &mut batches).await?;
    Ok(created)
}

/// Projects the logged events of each target node's batch and empties the batches.
pub async fn flush_projection_batches(
    targets: &[(NodeId, Arc<DriverContext>)],
    batches: &mut [Vec<(Ulid, Ulid)>],
) -> Result<(), BoxError> {
    for (slot, batch) in batches.iter_mut().enumerate() {
        if batch.is_empty() {
            continue;
        }
        let drained: Vec<(Ulid, Ulid)> = std::mem::take(batch);
        project_logged_events(targets[slot].1.as_ref(), drained)
            .await
            .map_err(|error| format!("projection failed: {error:?}"))?;
    }
    Ok(())
}

/// The load test payload: a scaffold for even indexes and an RO-Crate otherwise.
pub fn mixed_payload(label: &str, writer: usize, index: usize, id: Ulid) -> CreateDocumentPayload {
    if index.is_multiple_of(2) {
        scaffold_payload(label, writer, index)
    } else {
        rocrate_payload(id)
    }
}

pub fn scaffold_payload(label: &str, writer: usize, index: usize) -> CreateDocumentPayload {
    CreateDocumentPayload::Scaffold {
        name: format!("Bench Dataset {label}-{writer}-{index}"),
        description: "Load test document".to_string(),
        date_published: "2026-06-10".to_string(),
        license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
    }
}

pub fn rocrate_payload(document_id: Ulid) -> CreateDocumentPayload {
    let jsonld = format!(
        r#"{{
  "@context": "https://w3id.org/ro/crate/1.2/context",
  "@graph": [
    {{
      "@id": "ro-crate-metadata.json",
      "@type": "CreativeWork",
      "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
      "about": {{"@id": "https://w3id.org/aruna/{document_id}"}}
    }},
    {{
      "@id": "https://w3id.org/aruna/{document_id}",
      "@type": "Dataset",
      "name": "Bench Crate {document_id}",
      "description": "Load test crate",
      "datePublished": "2026-06-10",
      "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}
    }}
  ]
}}"#
    );
    CreateDocumentPayload::RoCrate { jsonld }
}

/// A replica node in its own temporary folder, with storage at the folder root and a
/// loopback net. `metadata` adds a metadata store; `holder` installs the production net
/// holder under a kept `Shutdown` in place of the test inbound handler.
pub async fn spawn_replica(
    realm_id: RealmId,
    metadata: bool,
    holder: bool,
) -> TestResult<TestNode> {
    spawn_replica_with(realm_id, None, metadata, holder, true).await
}

/// [`spawn_replica`] with a fixed node key, and without task queues when `start_tasks` is
/// false, so a test drives every timer by hand.
pub async fn spawn_replica_with(
    realm_id: RealmId,
    secret_key: Option<iroh::SecretKey>,
    metadata: bool,
    holder: bool,
    start_tasks: bool,
) -> TestResult<TestNode> {
    let temp_dir = tempfile::tempdir()?;
    let storage = FjallStorage::open(temp_dir.path().to_str().ok_or("invalid temp path")?)?;
    let net_config = NetConfig {
        bind_addr: "127.0.0.1:0".parse().expect("valid bind addr"),
        realm_id,
        secret_key,
        discovery_method: DiscoveryMethod::None,
        relay_method: RelayMethod::None,
        ..NetConfig::default()
    };
    let net = NetHandle::new(net_config, storage.clone()).await?;
    let task_handle = TaskHandle::new();
    let graph_handle = match metadata {
        true => {
            storage.install_metadata_indexes(temp_dir.path().join("metadata"));
            Some(aruna_rdf_graph::GraphHandle::open(
                temp_dir.path().join("metadata"),
                net.node_id(),
                Some(net.document_sync_node()),
                storage.clone(),
                Default::default(),
            )?)
        }
        false => None,
    };
    let jobs_runtime = JobsRuntime::new();
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: Some(net.clone()),
        blob_handle: None,
        graph_handle,
        task_handle: Some(task_handle.clone()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: Some(jobs_runtime.clone()),
        query_handle: None,
    });
    let shutdown = Shutdown::new();
    let incoming = if holder {
        let limits = RoCrateLimits::default();
        initialize_net_holder(
            context.clone(),
            limits,
            Default::default(),
            jobs_runtime.clone(),
            &shutdown,
        );
        None
    } else {
        initialize_incoming_fixture(context.clone())
    };
    if start_tasks {
        start_task_queues(context.clone(), task_handle, jobs_runtime, &shutdown).await;
    }
    Ok(TestNode {
        temp_dir: Some(temp_dir),
        net,
        context,
        kind: RealmNodeKind::Management,
        shutdown: holder.then_some(shutdown),
        _incoming: incoming,
    })
}

/// Spawns `count` meshed replicas; see [`spawn_replica`].
pub async fn spawn_replicas(
    realm_id: RealmId,
    count: usize,
    metadata: bool,
    holder: bool,
) -> TestResult<Vec<TestNode>> {
    let spawned = (0..count).map(|_| spawn_replica(realm_id, metadata, holder));
    let nodes = try_join_all(spawned).await?;
    mesh(nodes.iter().map(|node| &node.net)).await;
    Ok(nodes)
}

pub async fn document_present(node: &TestNode, group_id: Ulid, document_id: Ulid) -> bool {
    drive(
        GetDocumentOperation::new(group_id, document_id),
        node.context.as_ref(),
    )
    .await
    .is_ok()
}

pub fn document_config(
    realm: &Topology,
    node: &TestNode,
    group_id: Ulid,
    document_id: Ulid,
    document_path: &str,
    payload: CreateDocumentPayload,
) -> CreateDocumentConfig {
    CreateDocumentConfig {
        actor: realm.actor(node),
        group_id,
        document_id,
        document_path: document_path.to_string(),
        public: true,
        payload,
    }
}

/// Creates a document on `node`, replays its event log, and returns the document's placement.
pub async fn create_document(
    realm: &Topology,
    node: &TestNode,
    group_id: Ulid,
    document_id: Ulid,
    document_path: &str,
    payload: CreateDocumentPayload,
) -> TestResult<PlacementRef> {
    let config = document_config(realm, node, group_id, document_id, document_path, payload);
    let created = drive_retry(
        || CreateDocumentOperation::new(config.clone()),
        node.context.as_ref(),
        &document_id.to_bytes(),
    )
    .await?;
    replay_event_log(node.context.as_ref()).await?;
    Ok(created.record.placement)
}

/// The default realm config with each of `nets` as a management node.
pub fn realm_config_for<'a>(
    nets: impl IntoIterator<Item = &'a NetHandle>,
    realm_id: RealmId,
) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.seed_default_placement();
    for net in nets {
        config.ensure_node(net.node_id(), RealmNodeKind::Management);
    }
    config
}

/// A local user of `realm_id` whose notification inbox `holder` holds under `realm_config`.
pub fn user_with_holder(
    realm_config: &RealmConfigDocument,
    holder: NodeId,
    realm_id: RealmId,
) -> UserId {
    for _ in 0..10_000 {
        let candidate = UserId::local(Ulid::generate(), realm_id);
        if matches!(resolve_inbox_holder(&candidate, realm_config), Ok(Some(node)) if node == holder)
        {
            return candidate;
        }
    }
    panic!("no user hashed to holder {holder} within the sampling bound");
}
