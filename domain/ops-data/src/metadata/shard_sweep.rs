//! Keeps the registry of this node to the documents of its shards: the entries of a shard it left
//! move aside and return when it holds the shard again.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    METADATA_INDEX_KEYSPACE, PENDING_PROJECTION_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use aruna_core::metadata::MetadataEffect;
use aruna_core::operation::Operation;
use aruna_core::placement::cover::{ShardSet, document_shard, metadata_shards};
use aruna_core::rows::{PrefixPages, decode, read_row};
use aruna_core::shard_records::{keeps_records, leave_records};
use aruna_core::storage_entries::pending_projection_target;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{Key, Value};
use aruna_ops_identity::shard::records::ShardRecordsOperation;

/// Registry rows read per page, and so records moved in one transaction at most.
const SWEEP_PAGE: usize = 256;
const CACHE_LIMIT: usize = 8;
/// After this time the registry is read again although the shards are the same: one may have come
/// and left between two runs, or a late document may have been entered behind a sweep.
const RECHECK_MS: u64 = 60 * 60 * 1_000;

/// What the sweeps of this process know: the shards the registry was last brought in line with,
/// those the previous run saw, and the served ones whose entries are all back.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ShardSweep {
    applied: Option<ShardSet>,
    applied_ms: u64,
    seen: Option<ShardSet>,
    entered: ShardSet,
}

type SweepTurn = Result<Next<ShardSweep>, IoError>;

/// One sweep. Entries return at once when this node serves their shard. They leave only after two
/// runs in a row saw the same shards, so reads that began before a shard left are over. A config
/// that changes meanwhile ends it without an effect on the rest, and the next run starts again.
#[derive(Debug, PartialEq)]
pub struct ShardSweepOperation {
    node_id: NodeId,
    realm_id: RealmId,
    sweep: ShardSweep,
    now_ms: u64,
    config: Option<(Value, RealmConfigDocument)>,
    kept: ShardSet,
    entering: VecDeque<PlacementRef>,
    is_settled: bool,
    pages: PrefixPages,
    /// The received documents that are not in the registry yet, read before and after `pages`: a
    /// marker goes only after its entry is written.
    markers: PrefixPages,
    is_waiting: bool,
    leaving: Vec<(MetadataRegistryRecord, Value)>,
    stage: SweepStage,
}

#[derive(Debug, PartialEq)]
enum SweepStage {
    Config,
    Enter,
    Page,
    Leave,
    Uncache,
    Markers,
}

impl ShardSweepOperation {
    pub fn new((node_id, realm_id): (NodeId, RealmId), sweep: ShardSweep) -> Self {
        Self {
            node_id,
            realm_id,
            sweep,
            now_ms: 0,
            config: None,
            kept: ShardSet::default(),
            entering: VecDeque::new(),
            is_settled: false,
            pages: PrefixPages::new(METADATA_INDEX_KEYSPACE, Vec::new(), SWEEP_PAGE),
            markers: marker_pages(),
            is_waiting: false,
            leaving: Vec::new(),
            stage: SweepStage::Config,
        }
    }
}

impl Operation for ShardSweepOperation {
    type Output = ShardSweep;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> SweepTurn {
        Ok(Next::Call(read_row(
            REALM_CONFIG_KEYSPACE,
            self.config_key(),
        )))
    }

    fn next(&mut self, result: IoResult) -> SweepTurn {
        match self.stage {
            SweepStage::Config => self.configured(result.value()?),
            SweepStage::Enter => {
                result.child::<bool, IoError>()??;
                self.next_shard()
            }
            SweepStage::Page => {
                let rows = self.pages.take(result)?;
                self.scanned(rows)
            }
            SweepStage::Leave => match result.child::<bool, IoError>()?? {
                true => self.uncache(),
                // The config or a record changed, so the next run decides again.
                false => Ok(Next::Done(std::mem::take(&mut self.sweep))),
            },
            // A node without a graph store has no cache to clear.
            SweepStage::Uncache => self.advance(),
            SweepStage::Markers => {
                let rows = self.markers.take(result)?;
                self.marked(&rows)
            }
        }
    }
}

impl ShardSweepOperation {
    fn config_key(&self) -> Key {
        Key::from(*self.realm_id.as_bytes())
    }

    fn configured(&mut self, value: Option<Value>) -> SweepTurn {
        // A node without a realm config places nothing yet.
        let Some(value) = value else {
            return Ok(Next::Done(std::mem::take(&mut self.sweep)));
        };
        let config = RealmConfigDocument::from_bytes(&value)
            .map_err(|error| IoError::Codec(error.to_string()))?;
        let keeps = |shard: &PlacementRef| keeps_records(&config, shard, self.node_id, self.now_ms);
        let shards = metadata_shards(&config, None);
        self.kept = shards.iter().filter(keeps).collect();
        // The target of an unfinished move may lack changes, so its old entries stay aside.
        let (served, _) = shards.split_served(&config, self.node_id);
        self.entering = (served.iter())
            .filter(|shard| !self.sweep.entered.contains(shard))
            .collect();
        let kept = Some(self.kept.clone());
        self.is_settled = self.sweep.seen == kept;
        self.sweep.seen = kept.clone();
        // A shard may leave again while its entries return, so the registry is read once more.
        let is_old = self.now_ms >= self.sweep.applied_ms.saturating_add(RECHECK_MS);
        if is_old || !self.entering.is_empty() || self.sweep.applied != kept {
            self.sweep.applied = None;
        }
        self.sweep.entered = served;
        self.config = Some((value, config));
        self.next_shard()
    }

    fn next_shard(&mut self) -> SweepTurn {
        self.stage = SweepStage::Enter;
        match self.entering.pop_front() {
            Some(shard) => {
                let enter = ShardRecordsOperation::new(self.realm_id, shard);
                Ok(Next::Call(IoCall::child(enter)))
            }
            None if self.is_settled && self.sweep.applied.is_none() => self.read_markers(),
            None => Ok(Next::Done(std::mem::take(&mut self.sweep))),
        }
    }

    fn read_markers(&mut self) -> SweepTurn {
        self.stage = SweepStage::Markers;
        Ok(Next::Call(self.markers.call()))
    }

    fn page(&mut self) -> SweepTurn {
        self.stage = SweepStage::Page;
        Ok(Next::Call(self.pages.call()))
    }

    fn scanned(&mut self, rows: Vec<(Key, Value)>) -> SweepTurn {
        let Some((value, config)) = &self.config else {
            return Err(IoError::Unfinished);
        };
        self.leaving.clear();
        for (_, bytes) in rows {
            let record: MetadataRegistryRecord = decode(&bytes)?;
            let shard = &record.placement;
            if !self.kept.contains(shard)
                && !keeps_records(config, shard, self.node_id, self.now_ms)
            {
                self.leaving.push((record, bytes));
            }
        }
        if self.leaving.is_empty() {
            return self.advance();
        }
        let held = (
            REALM_CONFIG_KEYSPACE,
            self.config_key(),
            Some(value.clone()),
        );
        self.stage = SweepStage::Leave;
        Ok(Next::Call(leave_records(held, &self.leaving).into_call()))
    }

    fn advance(&mut self) -> SweepTurn {
        if !self.pages.done() {
            return self.page();
        }
        self.markers = marker_pages();
        self.read_markers()
    }

    /// The registry matches the shards once no received document of a left shard waits to be
    /// entered. As long as one does, the next run looks again.
    fn marked(&mut self, rows: &[(Key, Value)]) -> SweepTurn {
        let left = |key: &Key| {
            let (_, config) = self.config.as_ref()?;
            let (document_id, _) = pending_projection_target(key)?;
            document_shard(config, document_id).filter(|shard| !self.kept.contains(shard))
        };
        self.is_waiting |= rows.iter().any(|(key, _)| left(key).is_some());
        if !self.is_waiting && !self.markers.done() {
            return self.read_markers();
        }
        if !self.pages.done() {
            return self.page();
        }
        if !self.is_waiting {
            self.sweep.applied = Some(std::mem::take(&mut self.kept));
            self.sweep.applied_ms = self.now_ms;
        }
        Ok(Next::Done(std::mem::take(&mut self.sweep)))
    }

    fn uncache(&mut self) -> SweepTurn {
        let members = (self.leaving.iter())
            .map(|(record, _)| {
                Effect::Metadata(MetadataEffect::UncacheRecord {
                    document_id: record.document_id,
                })
            })
            .collect();
        self.stage = SweepStage::Uncache;
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members,
            limit: CACHE_LIMIT,
            form: GroupForm::All { deadline: None },
        })))
    }
}

fn marker_pages() -> PrefixPages {
    PrefixPages::new(PENDING_PROJECTION_KEYSPACE, Vec::new(), SWEEP_PAGE)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::keyspaces::LEFT_RECORD_KEYSPACE;
    use aruna_core::placement::resolve_shard_holders;
    use aruna_core::storage_entries::{pending_projection_key, registry_write_entries};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::RealmNodeKind;
    use aruna_core::structs::placement::record::METADATA_HANDLE;
    use aruna_core::structs::placement::transition::{
        BucketPlan, PlacementTransition, TransitionLimits, TransitionPlan,
    };
    use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};
    use aruna_core::user::id::UserId;
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_runner::testing::{memory_context, scan_prefix, write_entries};
    use ulid::Ulid;

    const REALM: RealmId = RealmId([1; 32]);

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    /// A realm of `nodes` nodes, which gives this node all shards or only some of them.
    fn config(nodes: u8) -> RealmConfigDocument {
        let mut config = RealmConfigDocument::default_for_realm(REALM, Vec::new());
        config.seed_default_placement();
        for seed in 1..=nodes {
            config.ensure_node(node(seed), RealmNodeKind::Server);
        }
        config
    }

    fn record(shard: PlacementRef) -> MetadataRegistryRecord {
        let document_id = Ulid::from_parts(u64::from(shard.shard) + 1, 3);
        MetadataRegistryRecord {
            realm_id: REALM,
            group_id: Ulid::from_parts(2, 2),
            document_id,
            document_path: format!("datasets/{}", shard.shard),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public: true,
            permission_path: String::new(),
            placement: shard,
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms: 1,
            establishing_event_id: Ulid::from_parts(4, 4),
            last_event_id: Ulid::from_parts(5, 5),
        }
    }

    /// The id of a document in a shard that only other nodes hold.
    fn left_document(realm: &RealmConfigDocument) -> Ulid {
        let left = (metadata_shards(realm, None).iter())
            .find(|shard| !keeps_records(realm, shard, node(1), 0))
            .expect("a shard of other nodes");
        let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
        let bucket = BucketId::new(left.shard as u16).unwrap();
        (MetaResourceId::from_parts(7, handle, bucket, 9).unwrap()).as_ulid()
    }

    async fn store_config(context: &DriverContext, config: &RealmConfigDocument) {
        let actor = Actor {
            node_id: node(1),
            user_id: UserId::nil(REALM),
            realm_id: REALM,
        };
        let row = (
            REALM_CONFIG_KEYSPACE,
            Key::from(*REALM.as_bytes()),
            Value::from(config.to_bytes(&actor).unwrap()),
        );
        write_entries(&context.storage_handle, vec![row]).await;
    }

    async fn rows(context: &DriverContext, space: &'static str) -> usize {
        scan_prefix(&context.storage_handle, space, b"").await.len()
    }

    async fn sweep(context: &DriverContext, state: ShardSweep) -> ShardSweep {
        let sweep = ShardSweepOperation::new((node(1), REALM), state);
        drive(sweep, context).await.expect("the sweep runs")
    }

    // Entries of left shards move aside in the second run that sees the change, and they all
    // come back when the node holds the shards again.
    #[tokio::test]
    async fn moves_and_returns() {
        let context = memory_context();
        let all = metadata_shards(&config(1), None);
        for shard in all.iter() {
            let entries = registry_write_entries(&record(shard)).unwrap();
            write_entries(&context.storage_handle, entries).await;
        }
        store_config(&context, &config(6)).await;
        let kept = (all.iter())
            .filter(|shard| keeps_records(&config(6), shard, node(1), 0))
            .count();
        assert!(kept > 0 && kept < all.len());

        let state = sweep(&context, ShardSweep::default()).await;
        assert_eq!(rows(&context, METADATA_INDEX_KEYSPACE).await, all.len());
        let state = sweep(&context, state).await;
        assert_eq!(rows(&context, METADATA_INDEX_KEYSPACE).await, kept);
        assert_eq!(rows(&context, LEFT_RECORD_KEYSPACE).await, all.len() - kept);

        store_config(&context, &config(1)).await;
        let state = sweep(&context, state).await;
        assert_eq!(rows(&context, METADATA_INDEX_KEYSPACE).await, all.len());
        assert_eq!(rows(&context, LEFT_RECORD_KEYSPACE).await, 0);
        let state = sweep(&context, state).await;
        assert_eq!(state.applied, Some(all));
    }

    // A node that gets a shard back may lack what the other holders changed since. Its old entries
    // stay aside until the move is finished.
    #[tokio::test]
    async fn unfinished_move_waits() {
        let context = memory_context();
        let mut realm = config(6);
        let shard = (metadata_shards(&realm, None).iter())
            .find(|shard| !keeps_records(&realm, shard, node(1), 0))
            .expect("a shard of other nodes");
        let entries = registry_write_entries(&record(shard)).unwrap();
        write_entries(&context.storage_handle, entries).await;
        store_config(&context, &realm).await;
        let state = sweep(&context, ShardSweep::default()).await;
        let mut state = sweep(&context, state).await;
        assert_eq!(rows(&context, LEFT_RECORD_KEYSPACE).await, 1);

        let old_holders = resolve_shard_holders(&realm, &shard);
        let target_holders = [&old_holders[..], &[node(1)]].concat();
        let plan = TransitionPlan {
            transition_id: Ulid::from_parts(9, 9),
            strategy_id: shard.strategy_id,
            buckets: vec![BucketPlan {
                bucket: shard.shard,
                old_holders,
                target_holders,
                predecessor_epoch: 0,
            }],
            target_map_epoch: 1,
            limits: TransitionLimits::default(),
            created_by: node(2),
            created_at_ms: 1,
        };
        (realm.placement_transitions).push(PlacementTransition::new(plan));
        assert!(keeps_records(&realm, &shard, node(1), 0));
        store_config(&context, &realm).await;
        for _ in 0..3 {
            state = sweep(&context, state).await;
        }
        assert_eq!(rows(&context, METADATA_INDEX_KEYSPACE).await, 0);
        assert_eq!(rows(&context, LEFT_RECORD_KEYSPACE).await, 1);
    }

    // A document of a left shard is entered right after the sweep read its place in the registry,
    // and its marker goes with that. The next sweep has to look again.
    #[test]
    fn entry_behind_sweep() {
        let realm = config(6);
        let actor = Actor {
            node_id: node(1),
            user_id: UserId::nil(REALM),
            realm_id: REALM,
        };
        let marker = pending_projection_key(left_document(&realm), Ulid::from_parts(1, 1));
        let kept = |shard: &PlacementRef| keeps_records(&realm, shard, node(1), 0);
        let state = ShardSweep {
            seen: Some(
                (metadata_shards(&realm, None).iter())
                    .filter(kept)
                    .collect(),
            ),
            ..ShardSweep::default()
        };
        let mut sweep = ShardSweepOperation::new((node(1), REALM), state);
        let mut turn = sweep.first();
        let mut is_entered = false;
        let state = loop {
            let answer = match turn.expect("the sweep goes on") {
                Next::Call(IoCall::Read(_)) => {
                    IoResult::Values(vec![Some(realm.to_bytes(&actor).unwrap().into())])
                }
                Next::Call(IoCall::Child(_)) => {
                    IoResult::Child(ChildOutcome::new(Ok::<bool, IoError>(true)))
                }
                Next::Call(IoCall::Page { space, .. }) => {
                    let waits = space == PENDING_PROJECTION_KEYSPACE && !is_entered;
                    is_entered |= space == METADATA_INDEX_KEYSPACE;
                    let rows = (waits.then(|| (marker.clone(), Value::from(Vec::new()))))
                        .into_iter()
                        .collect();
                    IoResult::Page { rows, next: None }
                }
                Next::Done(state) => break state,
                other => panic!("unexpected call: {other:?}"),
            };
            turn = sweep.next(answer);
        };
        assert!(is_entered);
        assert_eq!(state.applied, None);
    }

    // A document that arrived before its shard left can still be entered after the sweep went
    // over the registry, so the sweeps go on until none waits.
    #[tokio::test]
    async fn late_entries_leave() {
        let context = memory_context();
        let realm = config(6);
        store_config(&context, &realm).await;
        let document_id = left_document(&realm);
        let left = document_shard(&realm, document_id).expect("the id names its shard");
        let marker = pending_projection_key(document_id, Ulid::from_parts(1, 1));
        let marker = (PENDING_PROJECTION_KEYSPACE, marker, Value::from(Vec::new()));
        write_entries(&context.storage_handle, vec![marker]).await;

        let state = sweep(&context, ShardSweep::default()).await;
        let state = sweep(&context, state).await;
        assert_eq!(state.applied, None);
        let entries = registry_write_entries(&record(left)).unwrap();
        write_entries(&context.storage_handle, entries).await;
        sweep(&context, state).await;
        assert_eq!(rows(&context, METADATA_INDEX_KEYSPACE).await, 0);
        assert_eq!(rows(&context, LEFT_RECORD_KEYSPACE).await, 1);
    }

    // A move to this node that is given up within a minute leaves entries that no run saw come. The
    // registry is read again after an hour, though the shards are the same.
    #[tokio::test]
    async fn unseen_entries_leave() {
        let context = memory_context();
        let realm = config(6);
        store_config(&context, &realm).await;
        let state = sweep(&context, ShardSweep::default()).await;
        let state = sweep(&context, state).await;
        assert!(state.applied.is_some());
        let left = document_shard(&realm, left_document(&realm)).expect("the id names its shard");
        let entries = registry_write_entries(&record(left)).unwrap();
        write_entries(&context.storage_handle, entries).await;

        let mut state = sweep(&context, state).await;
        assert_eq!(rows(&context, LEFT_RECORD_KEYSPACE).await, 0);
        state.applied_ms -= RECHECK_MS;
        sweep(&context, state).await;
        assert_eq!(rows(&context, LEFT_RECORD_KEYSPACE).await, 1);
        assert_eq!(rows(&context, METADATA_INDEX_KEYSPACE).await, 0);
    }
}
