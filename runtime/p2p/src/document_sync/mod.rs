//! Owns the document sync service: its state, peer budgets and the parts that run sync.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use ::irokle::storage::StoragePressure;
use ::irokle::{DatabaseStorage, PeerId, TopicEviction};
use aruna_core::document::{DocumentEvent, DocumentEvictedDocument};
use aruna_core::handle::StoragePort;
use aruna_core::id::{DhtKeyId, NodeId};
use aruna_core::keyspaces::SYNC_SPACE_PREFIX;
use aruna_core::node::state::{author_series_row, decode_series};
use aruna_core::persistence::FjallPersistPolicy;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::placement::transition::DrainLimit;
use aruna_core::structs::sync_quarantine::{SyncQuarantineIdentity, SyncRejection};
use aruna_core::types::Value;
use commonstorage::{Database, Durability, Keyspace, KeyspaceOptions};
use parking_lot::{Mutex, RwLock};
use tracing::warn;

use crate::error::{NetError, Result};
use crate::streams::PeerKinds;

mod away;
mod commit;
pub(crate) mod cursor;
mod eviction;
mod inbound;
mod peers;
mod publish;
mod published;
pub(crate) mod reconcile;
pub(crate) mod storage;
mod sync;
mod topics;
pub mod undelivered;

use self::away::AwayPeers;
use self::published::*;

const PEER_SYNC_TIMEOUT: Duration = Duration::from_secs(30);
const OUTBOUND_PEER_LIMIT: usize = 8;
const SYNC_FANOUT_DOMAIN: &[u8] = b"aruna-document-sync-fanout-v1";
const SYNC_FANOUT_KEYSPACE: &str = "document-sync-fanout";
/// The most a database writes again at once: one compaction merges about 30 tables of 64 MiB.
const UPKEEP_BYTES: u64 = 2 << 30;
const SYNC_MESSAGE_LIMIT: usize = 4_096;
const SYNC_STREAM_BYTES: usize = 256 * 1024 * 1024;
// A frame is meaningful progress; a byte trickle cannot retain a permit forever.
const INBOUND_FRAME_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const INBOUND_STREAM_TIMEOUT: Duration = Duration::from_secs(30 * 60);
// Admission budgets: worst-case inbound cost is bounded before any stream is
// drained, per pushing peer and for the node as a whole.
const INBOUND_PEER_STREAMS: usize = 8;
const INBOUND_GLOBAL_STREAMS: usize = 64;
// Aggregate buffered-byte ceilings, well below 64 independent 256 MiB streams,
// so concurrent streams cannot pin more memory than the node can absorb.
const INBOUND_PEER_BYTES: usize = 512 * 1024 * 1024;
const INBOUND_GLOBAL_BYTES: usize = 2 * 1024 * 1024 * 1024;
const FRAME_LEN_LIMIT: usize = 16 * 1024 * 1024;
const REPLAY_BATCH_LIMIT: usize = 1_024;
/// Bounds concurrent co-holder genesis probes so a large holder set cannot open
/// an unbounded number of simultaneous sync streams.
const SHARD_PROBE_CONCURRENCY: usize = 8;

/// Sets of topics that got events from a peer this node asked.
pub(crate) type FetchedTopics = tokio::sync::mpsc::UnboundedReceiver<BTreeSet<::irokle::TopicId>>;

#[derive(Clone)]
pub struct DocumentSyncService {
    node: ::irokle::Irokle<::irokle::DatabaseStorage>,
    net: Arc<::irokle::net::IrohNet<::irokle::DatabaseStorage>>,
    db: Database,
    fanout_cursors: Keyspace,
    /// The oplog op each local publish became, so a repeated publish appends nothing.
    published: Keyspace,
    publish_locks: Arc<Vec<Mutex<()>>>,
    /// The topics with more than one page left. A cursor stays while an event of its page waits.
    read_ahead: Arc<Mutex<BTreeMap<::irokle::TopicId, ReadAhead>>>,
    delivery: Arc<undelivered::DeliveryWatch>,
    /// When a node restored from a backup was opened. The backup may lack own events from before.
    restored_ms: Option<u64>,
    persist_policy: FjallPersistPolicy,
    pub(crate) storage: Arc<dyn StoragePort>,
    default_peers: Arc<RwLock<BTreeSet<PeerId>>>,
    shard_publishers: Arc<RwLock<BTreeMap<::irokle::TopicId, ShardPublisherPolicy>>>,
    reconcile_lock: Arc<tokio::sync::Mutex<()>>,
    /// Runs what follows a commit off the storage thread.
    runtime: tokio::runtime::Handle,
    eviction_rx: Arc<Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<TopicEviction>>>>,
    /// The topics whose events a sync of this node fetched, also one that runs in the background.
    fetched_rx: Arc<Mutex<Option<FetchedTopics>>>,
    // Buckets each unreleased journal entry may re-emit onto, so a bucket's
    // drain need not rescan the journal; `None` marks an undecoded recovery.
    eviction_buckets: Arc<RwLock<BTreeMap<::irokle::EvictionKey, Option<Vec<PlacementRef>>>>>,
    // Realm this service serves; shard-classed targets carry no realm id of
    // their own, so their topic derivation reads it from here.
    realm_id: RealmId,
    inbound_budget: Arc<InboundSyncBudget>,
    away: Arc<AwayPeers>,
    // Peers configured at open; they admit inbound sync only during bootstrap,
    // after which only the current sync-eligible set is authoritative.
    configured_peers: BTreeSet<PeerId>,
    // Flips true on the first realm-config-driven peer refresh, after which
    // `configured_peers` no longer grant admission.
    realm_config_materialized: Arc<AtomicBool>,
    // Realm-config kind table shared with the accept loop, so the dial side
    // applies the same node-kind boundary. Empty until the embedder attaches it.
    peer_kinds: PeerKinds,
}

impl DocumentSyncService {
    pub fn open(
        endpoint: iroh::Endpoint,
        storage: impl Into<Arc<dyn StoragePort>>,
        peer_nodes: &[NodeId],
        alpns: Vec<Vec<u8>>,
        runtime: ::irokle::net::IrohRuntimeConfig,
        realm_id: RealmId,
    ) -> Result<Self> {
        let options = SyncOptions {
            alpns,
            runtime,
            persist_policy: FjallPersistPolicy::default(),
        };
        Self::open_with_policy(endpoint, storage, peer_nodes, options, realm_id)
    }

    /// Opens the service on the node database behind `storage`, beside the rows of the node.
    pub fn open_with_policy(
        endpoint: iroh::Endpoint,
        storage: impl Into<Arc<dyn StoragePort>>,
        peer_nodes: &[NodeId],
        options: SyncOptions,
        realm_id: RealmId,
    ) -> Result<Self> {
        let SyncOptions {
            alpns,
            runtime,
            persist_policy,
        } = options;
        let storage: Arc<dyn StoragePort> = storage.into();
        let default_peers: BTreeSet<PeerId> = peer_nodes.iter().map(node_to_peer).collect();
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|error| NetError::Bootstrap(error.to_string()))?;
        let db = storage.database().ok_or_else(|| {
            NetError::Bootstrap("document sync needs the database of the node".to_string())
        })?;
        let open = |name: &str| {
            db.keyspace(
                &format!("{SYNC_SPACE_PREFIX}{name}"),
                KeyspaceOptions::default(),
            )
            .map_err(|error| NetError::Bootstrap(error.to_string()))
        };
        let fanout_cursors = open(SYNC_FANOUT_KEYSPACE)?;
        let published = open(PUBLISHED_KEYSPACE)?;
        let durability = persist_mode(persist_policy);
        let events = DatabaseStorage::open_shared(
            db.clone(),
            SYNC_SPACE_PREFIX,
            durability,
            disk_pressure(&db),
        )
        .map_err(|error| NetError::Bootstrap(error.to_string()))?;
        let node = ::irokle::Irokle::builder()
            .with_iroh_secret_key(endpoint.secret_key())
            .with_author_series(author_series(&db)?)
            .with_peer_whitelist(default_peers.clone())
            .with_storage(events)
            .build()
            .map_err(|error| NetError::Bootstrap(error.to_string()))?;
        let (eviction_tx, eviction_rx) = tokio::sync::mpsc::unbounded_channel();
        let (fetched_tx, fetched_rx) = tokio::sync::mpsc::unbounded_channel();
        let net = Arc::new(
            ::irokle::net::IrohNet::new_with_alpns_config_and_sink(
                endpoint,
                node.clone(),
                alpns,
                runtime,
                Some(eviction_tx),
            )
            .and_then(|net| net.with_received_sink(fetched_tx))
            .map_err(|error| NetError::Bootstrap(error.to_string()))?,
        );
        net.start_configured_resync_loop()
            .map_err(|error| NetError::Bootstrap(error.to_string()))?;
        // Seeded before any drain can observe the service: an entry left by an
        // interrupted handoff must block its bucket from the first tick on.
        let eviction_buckets: BTreeMap<::irokle::EvictionKey, Option<Vec<PlacementRef>>> = node
            .pending_evictions()
            .map_err(|error| NetError::Bootstrap(error.to_string()))?
            .iter()
            .map(|eviction| (eviction.key(), None))
            .collect();

        let restored = node.author_series() > 0;
        Ok(Self {
            node,
            net,
            db,
            fanout_cursors,
            published,
            publish_locks: Arc::new((0..PUBLISH_LOCKS).map(|_| Mutex::new(())).collect()),
            read_ahead: Arc::default(),
            delivery: Arc::default(),
            restored_ms: restored.then(aruna_clock::unix_timestamp_millis),
            persist_policy,
            storage,
            default_peers: Arc::new(RwLock::new(default_peers.clone())),
            shard_publishers: Arc::new(RwLock::new(BTreeMap::new())),
            reconcile_lock: Arc::new(tokio::sync::Mutex::new(())),
            runtime: handle,
            eviction_rx: Arc::new(Mutex::new(Some(eviction_rx))),
            fetched_rx: Arc::new(Mutex::new(Some(fetched_rx))),
            eviction_buckets: Arc::new(RwLock::new(eviction_buckets)),
            realm_id,
            inbound_budget: Arc::new(InboundSyncBudget::default()),
            away: Arc::default(),
            configured_peers: default_peers,
            realm_config_materialized: Arc::new(AtomicBool::new(false)),
            peer_kinds: PeerKinds::default(),
        })
    }

    pub fn node(&self) -> ::irokle::Irokle<::irokle::DatabaseStorage> {
        self.node.clone()
    }

    pub fn database(&self) -> Database {
        self.db.clone()
    }

    /// Waits for the reconcile lock and keeps it while the guard lives.
    pub(crate) async fn hold_reconcile(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.reconcile_lock).lock_owned().await
    }

    pub async fn shutdown(&self) {
        self.net.shutdown().await;
        if let Err(error) = self.db.sync(Durability::SyncAll) {
            warn!(error = %error, "Failed to persist document sync database on shutdown");
        }
    }
}

impl std::fmt::Debug for DocumentSyncService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DocumentSyncService")
            .field("peer_id", &self.node.peer_id())
            .finish_non_exhaustive()
    }
}

/// The cursor the last page of a topic began at, how far it was read since and whether to its end.
type ReadAhead = (Value, ::irokle::ActorClock, bool);

/// The protocols a document sync service accepts, its network runtime and how it persists writes.
#[derive(Debug)]
pub struct SyncOptions {
    pub alpns: Vec<Vec<u8>>,
    pub runtime: ::irokle::net::IrohRuntimeConfig,
    pub persist_policy: FjallPersistPolicy,
}

/// One journalled eviction: the payloads Irokle removed with the losing chain,
/// plus the key that releases them once their outbox rows are committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingEviction {
    pub key: ::irokle::EvictionKey,
    pub documents: Vec<DocumentEvictedDocument>,
}

/// Shard genesis probe outcome. A rank-0 holder may create a genesis only when
/// every co-holder was reached (`unreachable` empty), none advertised it, and
/// every reached co-holder confirmed unknown; otherwise creation is withheld.
#[derive(Clone, Debug, Default)]
pub struct ShardGenesisProbe {
    /// Probed topics at least one reached co-holder already has a genesis for.
    pub known_co_holder: BTreeSet<::irokle::TopicId>,
    /// Probed topics a reached co-holder neither advertised nor positively
    /// confirmed unknown: it holds the topic but the prober may not open it yet,
    /// so a fresh genesis would fork. Possibly-existing ⇒ creation withheld.
    pub unconfirmed: BTreeSet<::irokle::TopicId>,
    /// Co-holders that could not be reached (empty ⇒ every co-holder answered).
    pub unreachable: Vec<NodeId>,
}

/// The series in which this node numbers its events, which a restore from a backup changes.
fn author_series(db: &Database) -> Result<u32> {
    let failed = |error: String| NetError::Bootstrap(error);
    let (space, key) = author_series_row();
    let rows = db.existing_keyspace(space);
    let rows = rows.map_err(|error| failed(error.to_string()))?;
    let row = rows.map(|rows| rows.get(&key)).transpose();
    let row = row.map_err(|error| failed(error.to_string()))?.flatten();
    decode_series(row.as_deref()).map_err(|error| failed(error.to_string()))
}

pub(crate) fn node_to_peer(node_id: &NodeId) -> PeerId {
    PeerId::from_bytes(*node_id.as_bytes())
}

struct DocumentEventBatch {
    cursor: ::irokle::ActorClock,
    events: Vec<(DocumentEvent, SyncQuarantineIdentity)>,
    /// Payloads that never decoded into an event. They are
    /// permanent by construction: no redelivery can make the bytes valid.
    rejections: Vec<SyncRejection>,
    /// Whether the topic holds more events behind the batch.
    more: bool,
}

#[derive(Default)]
struct PublishEventsOutcome {
    published_indices: Vec<usize>,
    /// Positions whose outbox row went with the commit of the event.
    settled: Vec<usize>,
    retry_indices: Vec<usize>,
    /// The first error with the position of its document.
    retry_error: Option<(usize, String)>,
    /// The lineage root each published event was found or appended on, by document position.
    lineages: BTreeMap<usize, [u8; 32]>,
}

impl PublishEventsOutcome {
    /// The lineage of each of `count` documents, `None` where it is unknown.
    fn lineage_list(&self, count: usize) -> Vec<Option<[u8; 32]>> {
        (0..count)
            .map(|index| self.lineages.get(&index).copied())
            .collect()
    }
}

#[derive(Debug)]
struct PeerSelection {
    peers: BTreeSet<PeerId>,
    truncated: bool,
    round: u64,
}

impl PeerSelection {
    /// The round to move on from, `None` where every peer was taken and none waits for its turn.
    fn turn(&self) -> Option<u64> {
        self.truncated.then_some(self.round)
    }
}

#[derive(Clone, Debug)]
struct ShardPublisherPolicy {
    current: BTreeSet<PeerId>,
    /// Where the history of each former holder ends, as it reported it itself.
    limits: BTreeMap<PeerId, DrainLimit>,
}

impl ShardPublisherPolicy {
    /// Whether an event of the lineage from `genesis` counts, or `None` if its author neither holds
    /// the shard nor reported a number. Such an author may be about to become a holder.
    fn allows(&self, event: &SyncQuarantineIdentity, genesis: ::irokle::OpId) -> Option<bool> {
        let wrote = |peer: &PeerId| event.actor.belongs_to(event.topic, *peer);
        // Who holds the shard again has no limit, so this one is final also while its author stays in
        // the set for a while.
        if let Some((_, limit)) = self.limits.iter().find(|(peer, _)| wrote(peer)) {
            let counts = event.actor_seq <= limit.last.get(&event.actor);
            return Some(limit.genesis == genesis && counts);
        }
        self.current.iter().any(wrote).then_some(true)
    }
}

/// Concurrent inbound sync stream counters. A stream takes its permit before
/// any byte of the payload is read, so an abusive peer costs one table entry
/// instead of a 256 MiB drain per stream.
#[derive(Debug, Default)]
struct InboundSyncBudget {
    state: Mutex<InboundSyncCounters>,
}

#[derive(Debug, Default)]
struct InboundSyncCounters {
    global: usize,
    per_peer: BTreeMap<PeerId, usize>,
    global_bytes: usize,
    per_peer_bytes: BTreeMap<PeerId, usize>,
}

impl InboundSyncBudget {
    fn acquire(self: &Arc<Self>, peer: PeerId) -> Option<InboundSyncPermit> {
        let mut state = self.state.lock();
        let held = state.per_peer.get(&peer).copied().unwrap_or(0);
        if state.global >= INBOUND_GLOBAL_STREAMS || held >= INBOUND_PEER_STREAMS {
            return None;
        }
        state.global += 1;
        *state.per_peer.entry(peer).or_insert(0) += 1;
        Some(InboundSyncPermit {
            budget: self.clone(),
            peer,
        })
    }

    // Reserves declared frame bytes against the per-peer and global ceilings
    // before the payload is allocated; false leaves both counters untouched.
    fn reserve_bytes(&self, peer: PeerId, bytes: usize) -> bool {
        // An empty frame reserves nothing, so it must not leave a per-peer entry behind.
        if bytes == 0 {
            return true;
        }
        let mut state = self.state.lock();
        let held = state.per_peer_bytes.get(&peer).copied().unwrap_or(0);
        if state.global_bytes.saturating_add(bytes) > INBOUND_GLOBAL_BYTES
            || held.saturating_add(bytes) > INBOUND_PEER_BYTES
        {
            return false;
        }
        state.global_bytes = state.global_bytes.saturating_add(bytes);
        *state.per_peer_bytes.entry(peer).or_insert(0) += bytes;
        true
    }

    fn release_bytes(&self, peer: PeerId, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut state = self.state.lock();
        state.global_bytes = state.global_bytes.saturating_sub(bytes);
        if let Some(held) = state.per_peer_bytes.get_mut(&peer) {
            *held = held.saturating_sub(bytes);
            if *held == 0 {
                state.per_peer_bytes.remove(&peer);
            }
        }
    }
}

struct InboundSyncPermit {
    budget: Arc<InboundSyncBudget>,
    peer: PeerId,
}

impl Drop for InboundSyncPermit {
    fn drop(&mut self) {
        let mut state = self.budget.state.lock();
        state.global = state.global.saturating_sub(1);
        if let Some(held) = state.per_peer.get_mut(&self.peer) {
            *held = held.saturating_sub(1);
            if *held == 0 {
                state.per_peer.remove(&self.peer);
            }
        }
    }
}

/// Holds a peer's buffered-byte reservation for the lifetime of one inbound
/// stream, releasing it on success, decode failure, cancellation, or drop.
struct InboundByteReservation {
    budget: Arc<InboundSyncBudget>,
    peer: PeerId,
    reserved: usize,
}

impl InboundByteReservation {
    fn new(budget: Arc<InboundSyncBudget>, peer: PeerId) -> Self {
        Self {
            budget,
            peer,
            reserved: 0,
        }
    }

    fn reserve(&mut self, bytes: usize) -> Result<()> {
        if !self.budget.reserve_bytes(self.peer, bytes) {
            return Err(NetError::AdmissionRejected(format!(
                "document sync byte budget exhausted for peer {}",
                self.peer
            )));
        }
        self.reserved = self.reserved.saturating_add(bytes);
        Ok(())
    }
}

impl Drop for InboundByteReservation {
    fn drop(&mut self) {
        self.budget.release_bytes(self.peer, self.reserved);
    }
}

/// The room on disk that admissions leave free for the upkeep of the whole node database, so its
/// other rows neither count twice nor stop the sync of a large node.
fn disk_pressure(db: &Database) -> StoragePressure {
    let db = db.clone();
    StoragePressure::default().with_upkeep(move || {
        Ok(match db.strengths().deletes_in_place {
            true => db.journal_bytes()?,
            false => db.disk_bytes()?.min(UPKEEP_BYTES),
        })
    })
}

/// Maps the persist policy to the durability of the sync rows.
fn persist_mode(policy: FjallPersistPolicy) -> Durability {
    match policy {
        FjallPersistPolicy::Buffer => Durability::Buffer,
        FjallPersistPolicy::SyncAll => Durability::SyncAll,
    }
}

fn select_sync_peers(
    candidates: impl IntoIterator<Item = PeerId>,
    local_peer: PeerId,
    subject: &[u8],
    round: u64,
) -> PeerSelection {
    let mut ranked = candidates
        .into_iter()
        .filter(|peer| *peer != local_peer)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|peer| (peer, peer_score(subject, peer)))
        .collect::<Vec<_>>();
    ranked.sort_unstable_by(|(left_peer, left_score), (right_peer, right_score)| {
        left_score
            .cmp(right_score)
            .then_with(|| left_peer.as_bytes().cmp(right_peer.as_bytes()))
    });
    let candidate_count = ranked.len();
    let selected = OUTBOUND_PEER_LIMIT.min(candidate_count);
    let start = if candidate_count == 0 {
        0
    } else {
        ((round as u128 * OUTBOUND_PEER_LIMIT as u128) % candidate_count as u128) as usize
    };
    let peers = (0..selected)
        .map(|offset| ranked[(start + offset) % candidate_count].0)
        .collect();
    PeerSelection {
        peers,
        truncated: candidate_count > selected,
        round,
    }
}

fn peer_score(subject: &[u8], peer: PeerId) -> [u8; 32] {
    let mut input = Vec::with_capacity(SYNC_FANOUT_DOMAIN.len() + subject.len() + 32);
    input.extend_from_slice(SYNC_FANOUT_DOMAIN);
    input.extend_from_slice(subject);
    input.extend_from_slice(peer.as_bytes());
    *DhtKeyId::from_data(&input).as_bytes()
}

#[cfg(test)]
pub(crate) mod tests;
