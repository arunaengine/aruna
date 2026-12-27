//! Publishes document events to sync topics and reports what was published or must retry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::commit::{EventRun, RunDocument, unknown_outcome, waited_out};
use super::published::event_key;
use super::{DocumentSyncService, PublishEventsOutcome, node_to_peer, persist_mode};
use crate::error::{NetError, Result};
use crate::shard_manifest::lineage_root;
use ::irokle::{
    BoundEvent, Event as _, PeerId, ReplicationPolicy, Storage as _, TopicControl, TopicGenesis,
};
use aruna_core::admin_documents::AdminDocumentEvent;
use aruna_core::document::{
    DocumentBatch, DocumentEvent, DocumentNetEvent, DocumentSyncPublish, HeldDomains, SettledRow,
};
use aruna_core::id::NodeId;
use aruna_core::persistence::FjallPersistPolicy;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::telemetry::duration_ms;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, error, info, warn};

/// Parts of one publish that run side by side at most, each with its own commits.
const PUBLISH_PARTS: usize = 4;
/// Documents that are worth a part of their own.
const PART_DOCUMENTS: usize = 128;
/// Documents one chunk of a publish locks and appends together at most.
const RUN_DOCUMENTS: usize = 2_048;
/// Documents one signed event carries at most, so that a peer applies it within one batch.
const PACK_DOCUMENTS: usize = 512;
/// Payload bytes after which a run is appended.
const RUN_BYTES: usize = 8 << 20;
/// Payload bytes one signed event carries. More documents of the topic go into the next event, so
/// one that is lost, late or refused stays cheap to send again. A larger document goes alone.
const PACK_BYTES: usize = 1 << 20;

/// The lineage an appended event may be reported on: the one read after the append, `None` when
/// the event left it, the read failed, or it differs from the lineage the event was `bound` to.
pub(in crate::document_sync) fn confirmed_lineage(
    read: Result<Option<[u8; 32]>>,
    bound: Option<[u8; 32]>,
) -> Option<[u8; 32]> {
    match read {
        Ok(Some(lineage)) if bound.is_none_or(|bound| bound == lineage) => Some(lineage),
        Ok(Some(_)) => {
            warn!("A received history moved a bound publish off its lineage");
            None
        }
        Ok(None) => {
            warn!("A published event left its lineage before the read");
            None
        }
        Err(error) => {
            warn!(%error, "Cannot read the lineage of a publish");
            None
        }
    }
}

/// The lineage an entry's topic must keep while it appends: the one the caller bound it to, else
/// the one an earlier entry of the batch was confirmed on, so a batch never spans two histories.
pub(in crate::document_sync) fn bound_lineage(
    expected: Option<[u8; 32]>,
    confirmed: &BTreeMap<::irokle::TopicId, [u8; 32]>,
    topic_id: ::irokle::TopicId,
) -> Option<[u8; 32]> {
    expected.or_else(|| confirmed.get(&topic_id).copied())
}

impl DocumentSyncService {
    pub async fn publish_documents(
        &self,
        documents: Vec<DocumentSyncPublish>,
        peers: Vec<NodeId>,
    ) -> DocumentNetEvent {
        self.publish_expecting(documents, peers, Vec::new(), Vec::new())
            .await
    }

    /// Publishes `documents`; one whose topic no longer has the lineage `expected` names at its
    /// position retries, and holds its topic and origin for the later ones. The outbox row that
    /// `rows` name at its position goes with the commit of its event.
    pub async fn publish_expecting(
        &self,
        documents: Vec<DocumentSyncPublish>,
        peers: Vec<NodeId>,
        expected: Vec<Option<[u8; 32]>>,
        rows: Vec<Option<SettledRow>>,
    ) -> DocumentNetEvent {
        let targets = documents
            .iter()
            .map(|document| document.target().clone())
            .collect::<Vec<_>>();
        match self
            .publish_events(documents, peers, (expected, rows))
            .await
        {
            Ok(outcome) if outcome.retry_indices.is_empty() => {
                let lineages = outcome.lineage_list(targets.len());
                DocumentNetEvent::DocumentsPublished {
                    targets,
                    lineages,
                    settled: outcome.settled,
                }
            }
            Ok(outcome) if outcome.published_indices.is_empty() => DocumentNetEvent::Error {
                target: outcome
                    .retry_indices
                    .first()
                    .and_then(|index| targets.get(*index).cloned())
                    .map(Box::new),
                error: outcome
                    .retry_error
                    .map(|(_, error)| error)
                    .unwrap_or_else(|| "Document sync topic not ready".to_string()),
            },
            Ok(outcome) => DocumentNetEvent::DocumentsPartiallyPublished {
                lineages: outcome.lineage_list(targets.len()),
                published_indices: outcome.published_indices,
                retry_indices: outcome.retry_indices,
                error: outcome
                    .retry_error
                    .map(|(_, error)| error)
                    .unwrap_or_else(|| "Document sync topic not ready".to_string()),
                settled: outcome.settled,
            },
            Err(error) => DocumentNetEvent::Error {
                target: None,
                error: error.to_string(),
            },
        }
    }

    pub async fn sync_document_event(
        &self,
        topic_id: ::irokle::TopicId,
        peers: Vec<NodeId>,
    ) -> DocumentNetEvent {
        match self.has_topic(topic_id) {
            Ok(true) => {
                let selection = match self.sync_peer_selection(&peers, &topic_id) {
                    Ok(selection) => selection,
                    Err(error) => {
                        return DocumentNetEvent::Error {
                            target: None,
                            error: error.to_string(),
                        };
                    }
                };
                self.log_peer_selection(topic_id, &selection);
                if let Err(error) = self.allow_sync_peers(&selection.peers) {
                    return DocumentNetEvent::Error {
                        target: None,
                        error: error.to_string(),
                    };
                }
                let turn = selection.turn();
                let result = self.sync_topic(topic_id, selection).await;
                if let Err(error) = self.advance_cursor(topic_id, turn) {
                    return DocumentNetEvent::Error {
                        target: None,
                        error: error.to_string(),
                    };
                }
                if let Err(error) = result {
                    if let Err(persist_error) = self.flush_database() {
                        return DocumentNetEvent::Error {
                            target: None,
                            error: persist_error.to_string(),
                        };
                    }
                    return DocumentNetEvent::Error {
                        target: None,
                        error: error.to_string(),
                    };
                }
            }
            Ok(false) => {
                if let Err(error) = self.bootstrap_from_peers(topic_id, &peers).await {
                    if let Err(persist_error) = self.flush_database() {
                        warn!(%persist_error, %topic_id, "Failed to persist document sync bootstrap cleanup");
                    }
                    return DocumentNetEvent::Error {
                        target: None,
                        error: error.to_string(),
                    };
                }
            }
            Err(error) => {
                return DocumentNetEvent::Error {
                    target: None,
                    error: error.to_string(),
                };
            }
        }
        if let Err(error) = self.flush_database() {
            return DocumentNetEvent::Error {
                target: None,
                error: error.to_string(),
            };
        }
        DocumentNetEvent::DocumentsSynced {
            topics: vec![topic_id],
        }
    }

    pub async fn sync_documents_event(
        &self,
        topic_ids: Vec<::irokle::TopicId>,
        peers: Vec<NodeId>,
    ) -> DocumentNetEvent {
        let sync_started = Instant::now();
        let target_count = topic_ids.len();

        let mut seen_topics = BTreeSet::new();
        let mut topic_ids_out: Vec<::irokle::TopicId> = Vec::new();
        let mut bootstrap_cursor_dirty = false;
        for topic_id in topic_ids {
            if !seen_topics.insert(topic_id) {
                continue;
            }
            match self.has_topic(topic_id) {
                Ok(true) => topic_ids_out.push(topic_id),
                Ok(false) => {
                    bootstrap_cursor_dirty = true;
                    // Join-only: an unknown genesis-less topic is skipped, not
                    // fatal; it arrives via gossip or a later anti-entropy pass.
                    match self.bootstrap_from_peers(topic_id, &peers).await {
                        Ok(()) => topic_ids_out.push(topic_id),
                        Err(error) => {
                            debug!(%topic_id, error = %error, "skipping unbootstrappable document sync topic");
                        }
                    }
                }
                Err(error) => {
                    return DocumentNetEvent::Error {
                        target: None,
                        error: error.to_string(),
                    };
                }
            }
        }

        if bootstrap_cursor_dirty && let Err(error) = self.flush_database() {
            return DocumentNetEvent::Error {
                target: None,
                error: error.to_string(),
            };
        }

        let bootstrap_elapsed = sync_started.elapsed();
        let topic_ids = topic_ids_out;
        let peer_sync_started = Instant::now();
        if let Err(error) = self.sync_topics(topic_ids.clone(), &peers, false).await {
            return DocumentNetEvent::Error {
                target: None,
                error: error.to_string(),
            };
        }
        let peer_sync_elapsed = peer_sync_started.elapsed();

        let flush_started = Instant::now();
        if let Err(error) = self.flush_database() {
            return DocumentNetEvent::Error {
                target: None,
                error: error.to_string(),
            };
        }
        let flush_elapsed = flush_started.elapsed();
        info!(
            event = "pipeline.sync.summary",
            targets = target_count,
            bootstrap_ms = duration_ms(bootstrap_elapsed),
            peer_sync_ms = duration_ms(peer_sync_elapsed),
            flush_ms = duration_ms(flush_elapsed),
            total_ms = duration_ms(sync_started.elapsed()),
            "Document sync batch summary"
        );
        DocumentNetEvent::DocumentsSynced { topics: topic_ids }
    }

    /// Brings `peers` what this node published to `topic_ids`, and names the topics whose own
    /// events still wait for a reconcile. What the peers have beyond that they bring themselves.
    pub async fn deliver_documents(
        &self,
        topic_ids: Vec<::irokle::TopicId>,
        peers: Vec<NodeId>,
    ) -> DocumentNetEvent {
        let started = Instant::now();
        let targets = topic_ids.len();
        let topic_ids: BTreeSet<_> = topic_ids.into_iter().collect();
        let topic_ids: Vec<_> = topic_ids.into_iter().collect();
        let delivered = async {
            self.sync_topics(topic_ids.clone(), &peers, true).await?;
            self.flush_database()?;
            self.unapplied_topics(topic_ids).await
        };
        match delivered.await {
            Ok(topics) => {
                let elapsed = duration_ms(started.elapsed());
                info!(
                    event = "pipeline.sync.summary",
                    targets,
                    unapplied = topics.len(),
                    peer_sync_ms = elapsed,
                    total_ms = elapsed,
                    "Document delivery summary"
                );
                DocumentNetEvent::DocumentsSynced { topics }
            }
            Err(error) => DocumentNetEvent::Error {
                target: None,
                error: error.to_string(),
            },
        }
    }

    async fn publish_events(
        &self,
        documents: Vec<DocumentSyncPublish>,
        peers: Vec<NodeId>,
        bounds: PublishBounds,
    ) -> Result<PublishEventsOutcome> {
        if documents.is_empty() {
            return Ok(PublishEventsOutcome::default());
        }
        let publish_started = Instant::now();
        let document_count = documents.len();
        let sync_peers = self.sync_peers(peers);
        self.allow_sync_peers(&sync_peers)?;
        let sync_peers = Arc::new(sync_peers);
        let parts = self.publish_parts(documents, bounds).into_iter();
        let running: Vec<_> = parts
            .map(|part| {
                let places: Vec<usize> = part.iter().map(|document| document.index).collect();
                let (service, sync_peers) = (self.clone(), sync_peers.clone());
                let run = move || service.publish_part(part, &sync_peers);
                (places, tokio::task::spawn_blocking(run))
            })
            .collect();
        let parts = running.len();
        let mut progress = PublishProgress::default();
        for (places, run) in running {
            let part = run.await;
            let part = part.map_err(|error| NetError::Bootstrap(error.to_string()));
            progress.join(part.flatten(), &places);
        }
        // With `SyncAll` each op this call appended was synced by its own commit. An op found from
        // an earlier process may still wait for a sync.
        if progress.found || self.persist_policy == FjallPersistPolicy::Buffer {
            self.flush_database()?;
        }
        let outcome = progress.outcome;
        let published_count = outcome.published_indices.len();
        info!(
            event = "pipeline.publish.summary",
            documents = document_count,
            published = published_count,
            retry = outcome.retry_indices.len(),
            existing = published_count.saturating_sub(progress.appended),
            settled = outcome.settled.len(),
            parts,
            joined = progress.joined,
            signed = progress.signed,
            total_ms = duration_ms(publish_started.elapsed()),
            "Document sync publish batch breakdown"
        );
        Ok(outcome)
    }

    /// Splits a publish into parts that never wait for each other: the documents of topics that
    /// share a publish lock stay together in their order. An admin origin keeps its order over all
    /// of its topics, so a publish with an admin event stays whole.
    pub(in crate::document_sync) fn publish_parts(
        &self,
        documents: Vec<DocumentSyncPublish>,
        (expected, rows): PublishBounds,
    ) -> Vec<Vec<PartDocument>> {
        let count = (documents.len() / PART_DOCUMENTS).clamp(1, PUBLISH_PARTS);
        let lock = |document: &DocumentSyncPublish| match document {
            DocumentSyncPublish::Upsert { target, change, .. }
            | DocumentSyncPublish::Delete { target, change, .. } => {
                Some(self.lock_place(target.sync_topic_id(self.realm_id, &change.placement)))
            }
            DocumentSyncPublish::AdminOperation { .. } | DocumentSyncPublish::AdminState { .. } => {
                None
            }
        };
        let locks: Option<Vec<usize>> = match count {
            1 => None,
            _ => documents.iter().map(lock).collect(),
        };
        let locks = locks.unwrap_or_default();
        let mut weights: BTreeMap<usize, usize> = BTreeMap::new();
        for lock in &locks {
            *weights.entry(*lock).or_default() += 1;
        }
        // The lock with most documents first, each to the part that has the fewest so far.
        let mut weights: Vec<_> = weights.into_iter().collect();
        weights.sort_by_key(|(_, weight)| std::cmp::Reverse(*weight));
        let (mut loads, mut owners) = (vec![0; count], BTreeMap::new());
        for (lock, weight) in weights {
            let lightest = (0..count).min_by_key(|part| loads[*part]).unwrap_or(0);
            loads[lightest] += weight;
            owners.insert(lock, lightest);
        }
        let (mut expected, mut rows) = (expected.into_iter(), rows.into_iter());
        let mut parts: Vec<Vec<PartDocument>> = Vec::new();
        parts.resize_with(count, Vec::new);
        for (index, document) in documents.into_iter().enumerate() {
            let part = locks.get(index).and_then(|lock| owners.get(lock));
            parts[part.copied().unwrap_or(0)].push(PartDocument {
                index,
                document,
                expected: expected.next().flatten(),
                row: rows.next().flatten(),
            });
        }
        parts.retain(|part| !part.is_empty());
        parts
    }

    /// Publishes the documents of one part in their order.
    fn publish_part(
        &self,
        documents: Vec<PartDocument>,
        sync_peers: &BTreeSet<PeerId>,
    ) -> Result<PublishProgress> {
        let mut progress = PublishProgress::default();
        let mut documents = documents.into_iter();
        loop {
            let entries: Vec<PublishEntry> = (documents.by_ref().take(RUN_DOCUMENTS))
                .map(|document| self.publish_entry(document))
                .collect();
            if entries.is_empty() {
                break;
            }
            // Held from the checks to the records, so no other publish appends an event between.
            let _locks = self.lock_topics(entries.iter().map(|entry| entry.place.topic_id));
            progress.recorded.clear();
            self.publish_entries(entries, sync_peers, &mut progress);
        }
        self.delivery.note(&progress.topics);
        // Member fan-out for admin publishes without explicit peers: the drain
        // sync stage pushes only to record peers, so publishing fans out itself.
        if sync_peers.is_empty() {
            for topic_id in &progress.topics {
                self.net.schedule_topic_recheck(*topic_id)?;
            }
        }
        Ok(progress)
    }

    /// The entry of `document`, with its event encoded.
    fn publish_entry(&self, document: PartDocument) -> PublishEntry {
        let PartDocument {
            index,
            document,
            expected,
            row,
        } = document;
        let allow_genesis = document.allow_genesis();
        let mut origin = None;
        let event = match document {
            DocumentSyncPublish::Upsert {
                event_id,
                target,
                bytes,
                change,
                ..
            } => DocumentEvent::Upsert {
                event_id,
                target,
                bytes,
                change,
            },
            DocumentSyncPublish::Delete {
                event_id,
                target,
                change,
                ..
            } => DocumentEvent::Delete {
                event_id,
                target,
                change,
            },
            DocumentSyncPublish::AdminState {
                target,
                state,
                placement,
                ..
            } => DocumentEvent::AdminState {
                target,
                state,
                placement,
            },
            DocumentSyncPublish::AdminOperation {
                target,
                event,
                placement,
                origin_signature,
                ..
            } => {
                origin = Some(event.origin_node_id);
                let signed = match origin_signature {
                    Some(signature) => Ok(signature),
                    None => self.sign_admin_event(&event, &placement),
                };
                let origin_signature = match signed {
                    Ok(signature) => signature,
                    Err(error) => {
                        // Retained, never counted as published: deleting
                        // the outbox row would lose the mutation.
                        error!(
                            event = "pipeline.publish.unsigned_admin",
                            origin = %event.origin_node_id,
                            %error,
                            "Refusing to publish an admin event this node cannot sign"
                        );
                        return PublishEntry {
                            place: EntryPlace {
                                index,
                                topic_id: target.sync_topic_id(self.realm_id, &placement),
                                origin,
                            },
                            allow_genesis,
                            may_create_topic: false,
                            expected,
                            relayed: false,
                            row: None,
                            event: Err(error),
                        };
                    }
                };
                DocumentEvent::AdminOperation {
                    target,
                    event,
                    placement,
                    origin_signature,
                }
            }
        };
        let author = match &event {
            DocumentEvent::AdminOperation { event, .. } => Some(event.origin_node_id),
            DocumentEvent::Upsert { change, .. } | DocumentEvent::Delete { change, .. } => {
                Some(change.current.actor)
            }
            // The realm signs a state, so none counts as applied like an own event.
            DocumentEvent::AdminState { .. } => None,
        };
        let event_ms = event.event_id().timestamp_ms();
        let recovered = self.restored_ms.is_some_and(|opened| event_ms < opened);
        let foreign = author.is_none_or(|author| node_to_peer(&author) != self.node.peer_id());
        let topic_id = (event.target()).sync_topic_id(self.realm_id, &event.placement());
        let encoded = event_key(topic_id, &event).and_then(|key| {
            let payload = event
                .to_payload()
                .map_err(|error| NetError::Bootstrap(error.to_string()))?;
            Ok((key, payload))
        });
        PublishEntry {
            place: EntryPlace {
                index,
                topic_id,
                origin,
            },
            allow_genesis,
            // Shard topics are join-only: only rank-0 creates the genesis, so a
            // publish onto a genesis-less shard defers the outbox record.
            may_create_topic: !event.target().uses_shard_topic(),
            expected,
            relayed: foreign || recovered,
            row: row.map(|row| (row, event.placement())),
            event: encoded,
        }
    }

    /// Publishes entries in their order. Neighbours whose topics stand ready share one append; any
    /// other entry goes alone, after the ones before it.
    fn publish_entries(
        &self,
        entries: Vec<PublishEntry>,
        sync_peers: &BTreeSet<PeerId>,
        progress: &mut PublishProgress,
    ) {
        let mut run = PublishRun::default();
        for entry in entries {
            match self.joining_genesis(&entry, &mut run, sync_peers, progress) {
                Some(genesis) => run.push(entry, genesis),
                None => {
                    self.append_run(std::mem::take(&mut run), sync_peers, progress);
                    self.publish_alone(entry, sync_peers, progress);
                }
            }
            if run.bytes >= RUN_BYTES {
                self.append_run(std::mem::take(&mut run), sync_peers, progress);
            }
        }
        self.append_run(run, sync_peers, progress);
    }

    /// The genesis `entry` is appended on if it can join `run`: its topic stands ready on the
    /// lineage the entry is bound to, and it is new. What cannot be read is left to the entry's own
    /// append.
    fn joining_genesis(
        &self,
        entry: &PublishEntry,
        run: &mut PublishRun,
        sync_peers: &BTreeSet<PeerId>,
        progress: &mut PublishProgress,
    ) -> Option<::irokle::OpId> {
        let (key, _) = entry.event.as_ref().ok()?;
        let EntryPlace {
            topic_id, origin, ..
        } = entry.place;
        // Asked on a copy, since a waiting record holds more domains and the run comes before it.
        if progress.held.clone().waits(topic_id, origin) || run.keys.contains(key) {
            return None;
        }
        let ready = run.topics.entry(topic_id);
        let genesis = (*ready.or_insert_with(|| self.ready_genesis(entry, sync_peers)))?;
        let bound = bound_lineage(entry.expected, &progress.confirmed, topic_id);
        if bound.is_some_and(|bound| bound != lineage_root(&genesis)) {
            return None;
        }
        // The publish locks keep every other own document event out until the chunk ends.
        if !progress.recorded.contains(&topic_id) {
            self.record_tail(topic_id).ok()?;
            progress.recorded.insert(topic_id);
        }
        matches!(self.published_op(topic_id, key), Ok(None)).then_some(genesis)
    }

    /// The genesis of the entry's topic if an append to it needs no change of the topic first.
    fn ready_genesis(
        &self,
        entry: &PublishEntry,
        sync_peers: &BTreeSet<PeerId>,
    ) -> Option<::irokle::OpId> {
        let topic_id = entry.place.topic_id;
        let state = self.node.storage().topic_state(&topic_id).ok()??;
        let wanted = match entry.may_create_topic {
            true => self.eligible_peers(sync_peers.iter().copied(), Some(topic_id)),
            false => BTreeSet::new(),
        };
        (state.event_type_id == DocumentBatch::TYPE_ID && wanted.is_subset(&state.members))
            .then_some(state.genesis)
    }

    /// Appends the entries of a run in one commit. If that certainly appended nothing, each entry
    /// goes alone; without a known outcome all of them retry, and the next drain finds what is there.
    fn append_run(
        &self,
        run: PublishRun,
        sync_peers: &BTreeSet<PeerId>,
        progress: &mut PublishProgress,
    ) {
        if run.entries.len() > 1 {
            let appended = self.event_run(&run).and_then(|run| self.commit_run(&run));
            match appended {
                Ok(appended) => {
                    progress.joined += run.entries.len();
                    progress.signed += appended.ops.len();
                    let done = run.places.iter().zip(appended.settled);
                    for (entry, ((pack, _), settled)) in run.entries.iter().zip(done) {
                        let lineage = lineage_root(&run.packs[*pack].genesis);
                        progress.append(entry.place, lineage, settled);
                    }
                    return;
                }
                // One that waited too long would wait as long again for each entry alone.
                Err(error) if unknown_outcome(&error) || waited_out(&error) => {
                    for entry in run.entries {
                        progress.retry(entry.place, &error);
                    }
                    return;
                }
                Err(error) => {
                    debug!(events = run.entries.len(), %error, "Publishing the events of a run one by one");
                }
            }
        }
        for entry in run.entries {
            self.publish_alone(entry, sync_peers, progress);
        }
    }

    /// The signed events of `run`, with what each document puts into their commit.
    fn event_run(&self, run: &PublishRun) -> Result<EventRun> {
        let mut events = Vec::with_capacity(run.packs.len());
        for pack in &run.packs {
            events.push(BoundEvent {
                topic_id: pack.topic_id,
                actor_id: self.node.own_actor(pack.topic_id),
                event: DocumentBatch::envelope(pack.payloads.clone())
                    .map_err(|error| NetError::Bootstrap(error.to_string()))?,
                genesis: pack.genesis,
            });
        }
        let documents = run.entries.iter().zip(&run.places);
        let documents = documents.filter_map(|(entry, place)| {
            let (key, _) = entry.event.as_ref().ok()?;
            Some(RunDocument {
                place: *place,
                relayed: entry.relayed,
                key: key.clone(),
                row: entry.row.clone(),
            })
        });
        Ok(EventRun {
            documents: documents.collect(),
            events,
        })
    }

    /// Publishes one entry, creating or extending its topic where it may. The caller holds the
    /// publish lock of the topic.
    fn publish_alone(
        &self,
        entry: PublishEntry,
        sync_peers: &BTreeSet<PeerId>,
        progress: &mut PublishProgress,
    ) {
        let place = entry.place;
        if entry.event.is_ok() && progress.held.waits(place.topic_id, place.origin) {
            progress.outcome.retry_indices.push(place.index);
            return;
        }
        if let Err(error) = self.publish_single(entry, sync_peers, progress) {
            progress.retry(place, &error);
        }
    }

    fn publish_single(
        &self,
        entry: PublishEntry,
        sync_peers: &BTreeSet<PeerId>,
        progress: &mut PublishProgress,
    ) -> Result<()> {
        let (key, payload) = entry.event?;
        let place = entry.place;
        let topic_id = place.topic_id;
        // A successor bound to a lineage appends only while its topic still has it.
        let bound = bound_lineage(entry.expected, &progress.confirmed, topic_id);
        // A repeated publish finds the op it became on the current lineage; a new one appends only
        // on the bound lineage, which Irokle checks inside its turn.
        self.record_tail(topic_id)?;
        if let Some(op) = self.published_op(topic_id, &key)? {
            progress.found = true;
            let lineage = self.found_lineage(op, bound, &key)?;
            progress.confirm(place, lineage);
            return Ok(());
        }
        let may_create = (entry.allow_genesis, entry.may_create_topic);
        let genesis = self.prepare_topic(topic_id, sync_peers, (may_create, bound))?;
        let mut run = PublishRun::default();
        let event = Ok((key, payload));
        run.push(PublishEntry { event, ..entry }, genesis);
        let appended = self.commit_run(&self.event_run(&run)?)?;
        let settled = appended.settled.first().is_some_and(|settled| *settled);
        progress.signed += 1;
        progress.append(place, lineage_root(&genesis), settled);
        Ok(())
    }

    /// Signs an admin envelope this node originated. A record carrying another
    /// origin must arrive already signed: re-signing here would substitute the
    /// relay's identity for the origin's.
    fn sign_admin_event(
        &self,
        event: &AdminDocumentEvent,
        placement: &PlacementRef,
    ) -> Result<iroh::Signature> {
        if node_to_peer(&event.origin_node_id) != self.node.peer_id() {
            return Err(NetError::PublisherUnauthorized(format!(
                "admin event originated by {} arrived unsigned",
                event.origin_node_id
            )));
        }
        let bytes = event
            .signing_bytes(placement)
            .map_err(|error| NetError::Bootstrap(error.to_string()))?;
        let signature = ::irokle::Signer::sign(self.node.signer(), &bytes)
            .map_err(|error| NetError::Bootstrap(error.to_string()))?;
        Ok(iroh::Signature::from_bytes(&signature.to_bytes()))
    }

    /// The genesis an event of the topic may be appended on, after the topic was created or got its
    /// missing peers where the event may do that. With a `bound` lineage it fails with
    /// `LineageMoved` once the topic has another one.
    pub(in crate::document_sync) fn prepare_topic(
        &self,
        topic_id: ::irokle::TopicId,
        sync_peers: &BTreeSet<PeerId>,
        ((allow_genesis, may_create_topic), bound): ((bool, bool), Option<[u8; 32]>),
    ) -> Result<::irokle::OpId> {
        let genesis = || -> Result<Option<::irokle::OpId>> {
            let state = self.node.storage().topic_state(&topic_id);
            let state = state.map_err(|error| NetError::Bootstrap(error.to_string()))?;
            Ok(state.map(|state| state.genesis))
        };
        let topic_missing = genesis()?.is_none();
        if topic_missing && !may_create_topic {
            return Err(NetError::Bootstrap(format!(
                "shard topic {topic_id} has no genesis yet; only its rank-0 holder creates it"
            )));
        }
        // Only the document's origin may mint its topic genesis. Any other
        // publisher waits (retryable) for that genesis to replicate in.
        if topic_missing && !allow_genesis {
            return Err(NetError::TopicNotReady(topic_id.to_string()));
        }
        if topic_missing && bound.is_some() {
            return Err(NetError::LineageMoved(topic_id.to_string()));
        }
        if may_create_topic {
            self.ensure_topic(topic_id, sync_peers, allow_genesis)?;
        }
        let Some(genesis) = genesis()? else {
            return Err(NetError::TopicNotReady(topic_id.to_string()));
        };
        if bound.is_some_and(|bound| bound != lineage_root(&genesis)) {
            return Err(NetError::LineageMoved(topic_id.to_string()));
        }
        Ok(genesis)
    }

    /// The lineage of an op an earlier publish became, read with its actor index entry; one off
    /// its `bound` lineage or the current one is forgotten, so the event appends again in order.
    fn found_lineage(
        &self,
        op: ::irokle::Op,
        bound: Option<[u8; 32]>,
        key: &[u8],
    ) -> Result<[u8; 32]> {
        let topic_id = op.signed.body.topic_id;
        if let Some(lineage) = confirmed_lineage(self.appended_lineage(&op), bound) {
            return Ok(lineage);
        }
        if let Err(error) = self.forget_published(key) {
            warn!(%topic_id, %error, "Cannot forget a moved publish");
        }
        Err(NetError::LineageMoved(topic_id.to_string()))
    }

    pub(in crate::document_sync) fn flush_database(&self) -> Result<()> {
        self.db
            .sync(persist_mode(self.persist_policy))
            .map_err(|error| NetError::Bootstrap(error.to_string()))
    }

    pub(in crate::document_sync) fn ensure_topic(
        &self,
        topic_id: ::irokle::TopicId,
        peers: &BTreeSet<PeerId>,
        allow_genesis: bool,
    ) -> Result<::irokle::TopicId> {
        let mut genesis_error = None;
        for _ in 0..2 {
            if let Some(state) = self
                .node
                .storage()
                .topic_state(&topic_id)
                .map_err(|error| NetError::Bootstrap(error.to_string()))?
            {
                if state.event_type_id != DocumentBatch::TYPE_ID {
                    return Err(NetError::Bootstrap(format!(
                        "Document sync topic {topic_id} has event type {}, expected {}",
                        state.event_type_id,
                        DocumentBatch::TYPE_ID
                    )));
                }
                let missing_peers = self
                    .eligible_peers(peers.iter().copied(), Some(topic_id))
                    .into_iter()
                    .filter(|peer| !state.members.contains(peer))
                    .collect::<Vec<_>>();
                if !missing_peers.is_empty() {
                    let actor_id = self.node.own_actor(topic_id);
                    let oplog = self.node.oplog();
                    for peer in missing_peers {
                        oplog
                            .create_control_op(
                                topic_id,
                                actor_id,
                                TopicControl::AddPeer { peer },
                                self.node.signer(),
                            )
                            .map_err(|error| NetError::Bootstrap(error.to_string()))?;
                    }
                    self.net.schedule_topic_recheck(topic_id)?;
                }
                return Ok(topic_id);
            }

            // Only the document's origin may mint the genesis; other publishers
            // wait (retryable) for it to replicate in.
            if !allow_genesis {
                return Err(NetError::TopicNotReady(topic_id.to_string()));
            }

            let actor_id = self.node.own_actor(topic_id);
            let genesis = TopicGenesis {
                event_type_id: DocumentBatch::TYPE_ID.to_string(),
                initial_peers: self.eligible_peers(peers.iter().copied(), Some(topic_id)),
                replication_policy: ReplicationPolicy::all(),
            };
            let oplog = self.node.oplog();
            match oplog.create_topic_genesis(topic_id, actor_id, genesis, self.node.signer()) {
                Ok(_) => {
                    self.net.schedule_topic_recheck(topic_id)?;
                    return Ok(topic_id);
                }
                // A concurrent admission may have created the topic between the
                // state read and the genesis commit; re-check and reuse it.
                Err(error) => genesis_error = Some(error),
            }
        }
        Err(NetError::Bootstrap(
            genesis_error
                .map(|error| error.to_string())
                .unwrap_or_else(|| format!("failed to ensure document sync topic {topic_id}")),
        ))
    }
}

/// The lineage and the outbox row of each document, by its position.
pub(in crate::document_sync) type PublishBounds = (Vec<Option<[u8; 32]>>, Vec<Option<SettledRow>>);

/// One document of a publish by its position there, with its lineage and outbox row.
pub(in crate::document_sync) struct PartDocument {
    pub(in crate::document_sync) index: usize,
    pub(in crate::document_sync) document: DocumentSyncPublish,
    expected: Option<[u8; 32]>,
    row: Option<SettledRow>,
}

/// One document of a publish with its event, ready to append.
struct PublishEntry {
    place: EntryPlace,
    allow_genesis: bool,
    may_create_topic: bool,
    /// The lineage the caller bound the event to.
    expected: Option<[u8; 32]>,
    /// Whether another node wrote the event, as with one that is relayed or outlived its history.
    relayed: bool,
    /// The outbox row that goes with the commit of the event, and the placement of the event.
    row: Option<(SettledRow, PlacementRef)>,
    /// The key the published op is recorded under, and the encoded event.
    event: Result<(Vec<u8>, Bytes)>,
}

/// Where an entry stands in the publish, and the domains whose order it keeps.
#[derive(Clone, Copy)]
struct EntryPlace {
    index: usize,
    topic_id: ::irokle::TopicId,
    /// The origin of an admin event.
    origin: Option<NodeId>,
}

/// Entries that share one append.
#[derive(Default)]
struct PublishRun {
    entries: Vec<PublishEntry>,
    /// The pack that carries each entry, and its position there.
    places: Vec<(usize, u32)>,
    /// The signed events to append, in their order.
    packs: Vec<EventPack>,
    /// The pack that the next document of a topic may join.
    open: BTreeMap<::irokle::TopicId, usize>,
    keys: BTreeSet<Vec<u8>>,
    /// The genesis of each topic asked for, `None` where the topic is not ready.
    topics: BTreeMap<::irokle::TopicId, Option<::irokle::OpId>>,
    bytes: usize,
}

/// Documents of one topic that one signed event carries.
struct EventPack {
    topic_id: ::irokle::TopicId,
    genesis: ::irokle::OpId,
    payloads: Vec<Bytes>,
    bytes: usize,
}

impl PublishRun {
    /// Takes in an entry. Its document joins the open pack of the topic while that has room, so the
    /// events of a topic keep the order of the entries. An admin event goes alone and closes the
    /// pack: each is signed by its origin, judged and synced by itself, and there are only few.
    fn push(&mut self, entry: PublishEntry, genesis: ::irokle::OpId) {
        let Ok((key, payload)) = &entry.event else {
            return;
        };
        let (topic_id, alone) = (entry.place.topic_id, entry.place.origin.is_some());
        let joined = self.open.remove(&topic_id).filter(|_| !alone);
        let joined = joined.filter(|pack| {
            let pack = &self.packs[*pack];
            pack.payloads.len() < PACK_DOCUMENTS && pack.bytes + payload.len() <= PACK_BYTES
        });
        let pack = joined.unwrap_or_else(|| {
            self.packs.push(EventPack {
                topic_id,
                genesis,
                payloads: Vec::new(),
                bytes: 0,
            });
            self.packs.len() - 1
        });
        if !alone {
            self.open.insert(topic_id, pack);
        }
        let position = self.packs[pack].payloads.len() as u32;
        self.packs[pack].payloads.push(payload.clone());
        self.packs[pack].bytes += payload.len();
        self.bytes += payload.len();
        self.keys.insert(key.clone());
        self.places.push((pack, position));
        self.entries.push(entry);
    }
}

/// What a publish left so far.
#[derive(Default)]
struct PublishProgress {
    outcome: PublishEventsOutcome,
    /// A retryable failure holds back the later events of its topic and admin origin, so none
    /// lands in the oplog ahead of it.
    held: HeldDomains,
    /// The lineage each topic's first confirmed entry of this batch stands on.
    confirmed: BTreeMap<::irokle::TopicId, [u8; 32]>,
    /// The topics that events were found or appended on.
    topics: BTreeSet<::irokle::TopicId>,
    /// Topics whose own ops all have their notes.
    recorded: BTreeSet<::irokle::TopicId>,
    /// Documents this publish appended, those of them that shared a commit, and the signed events
    /// that carry them.
    appended: usize,
    joined: usize,
    signed: usize,
    /// Whether an event was found that an earlier publish had appended.
    found: bool,
}

impl PublishProgress {
    /// Takes in what a part with the documents at `places` left. One that broke off leaves them
    /// for a later publish, and of several errors that of the first document is reported.
    fn join(&mut self, part: Result<Self>, places: &[usize]) {
        let part = part.unwrap_or_else(|error| {
            let mut broken = Self::default();
            broken.outcome.retry_indices = places.to_vec();
            let first = places.first().copied().unwrap_or_default();
            broken.outcome.retry_error = Some((first, error.to_string()));
            broken
        });
        let (outcome, other) = (&mut self.outcome, part.outcome);
        outcome.published_indices.extend(other.published_indices);
        outcome.published_indices.sort_unstable();
        outcome.settled.extend(other.settled);
        outcome.settled.sort_unstable();
        outcome.retry_indices.extend(other.retry_indices);
        outcome.retry_indices.sort_unstable();
        let errors = [outcome.retry_error.take(), other.retry_error].into_iter();
        outcome.retry_error = errors.flatten().min_by_key(|(place, _)| *place);
        outcome.lineages.extend(other.lineages);
        self.appended += part.appended;
        self.joined += part.joined;
        self.signed += part.signed;
        self.found |= part.found;
    }

    fn confirm(&mut self, place: EntryPlace, lineage: [u8; 32]) {
        self.confirmed.entry(place.topic_id).or_insert(lineage);
        self.outcome.lineages.insert(place.index, lineage);
        self.outcome.published_indices.push(place.index);
        self.topics.insert(place.topic_id);
    }

    /// Takes in an event this publish appended, and whether its outbox row went with it.
    fn append(&mut self, place: EntryPlace, lineage: [u8; 32], settled: bool) {
        self.confirm(place, lineage);
        self.appended += 1;
        if settled {
            self.outcome.settled.push(place.index);
        }
    }

    /// Leaves the entry for a later publish and holds back what must stay behind it.
    fn retry(&mut self, place: EntryPlace, error: &NetError) {
        self.outcome.retry_indices.push(place.index);
        let reason = &mut self.outcome.retry_error;
        reason.get_or_insert_with(|| (place.index, error.to_string()));
        self.held.hold(place.topic_id, place.origin);
    }
}
