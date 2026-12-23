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

/// What the sweeps of this process know: the shards the registry was last brought in line with,
/// and those the previous run saw.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ShardSweep {
    applied: Option<ShardSet>,
    seen: Option<ShardSet>,
}

type SweepTurn = Result<Next<ShardSweep>, IoError>;

/// One sweep. It acts only once two runs in a row saw the same shards, so reads that began
/// before a shard left are over, and does nothing while the shards stay the same. A config that
/// changes meanwhile ends it without an effect on the rest, and the next run starts again.
#[derive(Debug, PartialEq)]
pub struct ShardSweepOperation {
    node_id: NodeId,
    realm_id: RealmId,
    sweep: ShardSweep,
    now_ms: u64,
    config: Option<(Value, RealmConfigDocument)>,
    kept: ShardSet,
    entering: VecDeque<PlacementRef>,
    pages: PrefixPages,
    /// The received documents that are not in the registry yet.
    markers: PrefixPages,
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
            pages: PrefixPages::new(METADATA_INDEX_KEYSPACE, Vec::new(), SWEEP_PAGE),
            markers: PrefixPages::new(PENDING_PROJECTION_KEYSPACE, Vec::new(), SWEEP_PAGE),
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
        self.kept = metadata_shards(&config, None)
            .iter()
            .filter(keeps)
            .collect();
        let kept = Some(self.kept.clone());
        let settled = self.sweep.seen == kept;
        self.sweep.seen = kept.clone();
        if self.sweep.applied == kept || !settled {
            return Ok(Next::Done(std::mem::take(&mut self.sweep)));
        }
        let before = self.sweep.applied.take().unwrap_or_default();
        self.entering = (self.kept.iter())
            .filter(|shard| !before.contains(shard))
            .collect();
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
            None => self.page(),
        }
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
        self.stage = SweepStage::Markers;
        Ok(Next::Call(self.markers.call()))
    }

    /// The registry matches the shards once no received document of a left shard waits to be
    /// entered. As long as one does, the next run looks again.
    fn marked(&mut self, rows: &[(Key, Value)]) -> SweepTurn {
        let left = |key: &Key| {
            let (_, config) = self.config.as_ref()?;
            let (document_id, _) = pending_projection_target(key)?;
            document_shard(config, document_id).filter(|shard| !self.kept.contains(shard))
        };
        let waiting = rows.iter().any(|(key, _)| left(key).is_some());
        if !waiting && !self.markers.done() {
            return Ok(Next::Call(self.markers.call()));
        }
        if !waiting {
            self.sweep.applied = Some(std::mem::take(&mut self.kept));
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

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::keyspaces::LEFT_RECORD_KEYSPACE;
    use aruna_core::storage_entries::{pending_projection_key, registry_write_entries};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::RealmNodeKind;
    use aruna_core::structs::placement::record::METADATA_HANDLE;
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
        assert_ne!(state.applied, state.seen);
        let state = sweep(&context, state).await;
        assert_eq!(state.applied, Some(all.clone()));
        assert_eq!(rows(&context, METADATA_INDEX_KEYSPACE).await, all.len());
        assert_eq!(rows(&context, LEFT_RECORD_KEYSPACE).await, 0);
    }

    // A document that arrived before its shard left can still be entered after the sweep went
    // over the registry, so the sweeps go on until none waits.
    #[tokio::test]
    async fn late_entries_leave() {
        let context = memory_context();
        let realm = config(6);
        store_config(&context, &realm).await;
        let shards = metadata_shards(&realm, None);
        let left = (shards.iter())
            .find(|shard| !keeps_records(&realm, shard, node(1), 0))
            .expect("a shard of other nodes");
        let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
        let bucket = BucketId::new(left.shard as u16).unwrap();
        let id = MetaResourceId::from_parts(7, handle, bucket, 9).unwrap();
        let marker = pending_projection_key(id.as_ulid(), Ulid::from_parts(1, 1));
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
}
