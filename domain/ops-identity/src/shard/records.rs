//! Makes the registry of a document shard whole before this node counts as its holder.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document_apply::ApplyError;
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::keyspaces::{LEFT_RECORD_KEYSPACE, PENDING_PROJECTION_KEYSPACE};
use aruna_core::metadata::{MetadataEffect, MetadataEvent};
use aruna_core::operation::Operation;
use aruna_core::placement::cover::document_shard;
use aruna_core::placement::shard_subject_bytes;
use aruna_core::row_plan::PlanOperation;
use aruna_core::rows::{PrefixPages, decode};
use aruna_core::shard_records::{EnterRecordsPlan, left_record_prefix};
use aruna_core::storage_entries::pending_projection_target;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;

use crate::document_repository::{GetConfigError, GetConfigOperation};

/// Records entered in one transaction, and markers read per page.
const RECORD_PAGE: usize = 256;
/// A document that waits longer than this to be entered keeps the shard from being whole; younger
/// ones are the usual delay between holders.
const ENTRY_DELAY_MS: u64 = 5_000;

type RecordsTurn = Result<Next<bool>, IoError>;

/// Enters the records this node moved aside when it left the shard, then answers whether no
/// received document of the shard still waits to be entered.
#[derive(Debug, PartialEq)]
pub struct ShardRecordsOperation {
    realm_id: RealmId,
    placement: PlacementRef,
    now_ms: u64,
    generation: Option<u64>,
    /// Whether records moved aside come back, which they do not on a node that leaves the shard.
    enters: bool,
    markers: PrefixPages,
    config: Option<RealmConfigDocument>,
    stage: RecordsStage,
}

#[derive(Debug, PartialEq)]
enum RecordsStage {
    Generation,
    Left,
    Entered,
    Cached,
    Config,
    Markers,
}

impl ShardRecordsOperation {
    pub fn new(realm_id: RealmId, placement: PlacementRef) -> Self {
        let space = PENDING_PROJECTION_KEYSPACE;
        Self {
            realm_id,
            placement,
            now_ms: 0,
            generation: None,
            enters: true,
            markers: PrefixPages::new(space, Vec::new(), RECORD_PAGE),
            config: None,
            stage: RecordsStage::Generation,
        }
    }

    /// Only answers whether a document still waits, for a node that left the shard.
    pub fn leaving(realm_id: RealmId, placement: PlacementRef) -> Self {
        Self {
            enters: false,
            ..Self::new(realm_id, placement)
        }
    }

    fn call(&mut self, stage: RecordsStage, call: IoCall) -> RecordsTurn {
        self.stage = stage;
        Ok(Next::Call(call))
    }

    fn read_config(&mut self) -> RecordsTurn {
        let config = GetConfigOperation::new(self.realm_id);
        self.call(RecordsStage::Config, IoCall::child(config))
    }

    /// The first page each time, since entered records leave the key space.
    fn left_page(&mut self) -> RecordsTurn {
        let prefix = left_record_prefix(&self.placement);
        let pages = PrefixPages::new(LEFT_RECORD_KEYSPACE, prefix, RECORD_PAGE);
        self.call(RecordsStage::Left, pages.call())
    }

    fn waiting(&self, keys: &[aruna_core::types::Key]) -> bool {
        let Some(config) = &self.config else {
            return true;
        };
        keys.iter().any(|key| {
            pending_projection_target(key).is_some_and(|(document_id, event_id)| {
                event_id.timestamp_ms().saturating_add(ENTRY_DELAY_MS) < self.now_ms
                    && document_shard(config, document_id) == Some(self.placement)
            })
        })
    }
}

fn metadata_call(effect: MetadataEffect) -> IoCall {
    IoCall::Effect(Box::new(Effect::Metadata(effect)))
}

impl Operation for ShardRecordsOperation {
    type Output = bool;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> RecordsTurn {
        if !self.enters {
            return self.read_config();
        }
        let generation = metadata_call(MetadataEffect::CacheGeneration);
        self.call(RecordsStage::Generation, generation)
    }

    fn next(&mut self, result: IoResult) -> RecordsTurn {
        match self.stage {
            RecordsStage::Generation => {
                // Without a graph store there is no cache to keep current.
                if let Ok(Event::Metadata(MetadataEvent::CacheGeneration { generation })) =
                    result.event()
                {
                    self.generation = Some(generation);
                }
                self.left_page()
            }
            RecordsStage::Left => {
                let (rows, _) = result.page()?;
                if rows.is_empty() {
                    return self.read_config();
                }
                let records = (rows.iter())
                    .map(|(_, value)| decode::<MetadataRegistryRecord>(value))
                    .collect::<Result<Vec<_>, _>>()?;
                // A save at the same time must not end the whole pass over the shards.
                let enter = move || {
                    let records = records.clone();
                    PlanOperation::new(EnterRecordsPlan { records })
                };
                let seed = shard_subject_bytes(&self.placement);
                let enter = IoCall::retry_with(enter, &seed);
                self.call(RecordsStage::Entered, enter)
            }
            RecordsStage::Entered => {
                let entered = result.child::<Vec<MetadataRegistryRecord>, ApplyError>()?;
                let records = entered.map_err(|error| IoError::Codec(error.to_string()))?;
                let cache = MetadataEffect::CacheRecords {
                    records,
                    generation: self.generation,
                };
                self.call(RecordsStage::Cached, metadata_call(cache))
            }
            RecordsStage::Cached => {
                let _ = result.event();
                self.left_page()
            }
            RecordsStage::Config => {
                self.config = result.child::<RealmConfigDocument, GetConfigError>()?.ok();
                let markers = self.markers.call();
                self.call(RecordsStage::Markers, markers)
            }
            RecordsStage::Markers => {
                let rows = self.markers.take(result)?;
                let keys: Vec<_> = rows.into_iter().map(|(key, _)| key).collect();
                if self.waiting(&keys) {
                    return Ok(Next::Done(false));
                }
                match self.markers.done() {
                    true => Ok(Next::Done(true)),
                    false => Ok(Next::Call(self.markers.call())),
                }
            }
        }
    }
}

#[cfg(test)]
mod call_tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::storage_entries::pending_projection_key;
    use aruna_core::structs::identity::realm::RealmNodeKind;
    use aruna_core::structs::placement::record::METADATA_HANDLE;
    use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};
    use aruna_core::types::{Key, Value};
    use ulid::Ulid;

    fn realm() -> RealmId {
        RealmId::from_bytes([1; 32])
    }

    fn config() -> RealmConfigDocument {
        let mut config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
        config.seed_default_placement();
        let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
        config.ensure_node(node, RealmNodeKind::Server);
        config
    }

    fn document(shard: u16) -> Ulid {
        let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
        let bucket = BucketId::new(shard).unwrap();
        MetaResourceId::from_parts(1, handle, bucket, 7)
            .unwrap()
            .as_ulid()
    }

    fn page(rows: Vec<(Key, Value)>) -> IoResult {
        IoResult::Page { rows, next: None }
    }

    /// Whether shard 3 is whole at `now_ms` while the event of a document in `shard` from second
    /// one still waits.
    fn whole(shard: u16, now_ms: u64) -> bool {
        let placement = document_shard(&config(), document(3)).unwrap();
        let mut records = ShardRecordsOperation::new(realm(), placement);
        records.first().unwrap();
        records.next(IoResult::Done).unwrap();
        records.next(page(Vec::new())).unwrap();
        entered(records, shard, now_ms)
    }

    fn entered(mut records: ShardRecordsOperation, shard: u16, now_ms: u64) -> bool {
        records.stamp(now_ms);
        let read = Ok::<_, GetConfigError>(config());
        records
            .next(IoResult::Child(ChildOutcome::new(read)))
            .unwrap();
        let event_id = Ulid::from_parts(1_000, 1);
        let marker = pending_projection_key(document(shard), event_id);
        match records.next(page(vec![(marker, Vec::new().into())])) {
            Ok(Next::Done(whole)) => whole,
            other => panic!("expected the verdict, got {other:?}"),
        }
    }

    #[test]
    fn waits_for_entries() {
        assert!(!whole(3, 60_000));
        // Another shard's document or one that just arrived does not hold the shard up.
        assert!(whole(4, 60_000));
        assert!(whole(3, 1_500));
    }

    // A node that left the shard brings nothing back, and only asks what still waits.
    #[test]
    fn leaving_enters_nothing() {
        let placement = document_shard(&config(), document(3)).unwrap();
        for (shard, is_clear) in [(3, false), (4, true)] {
            let mut records = ShardRecordsOperation::leaving(realm(), placement);
            records.first().unwrap();
            assert_eq!(records.stage, RecordsStage::Config);
            assert_eq!(entered(records, shard, 60_000), is_clear);
        }
    }
}
