//! Publishes document events to sync topics and reports what was published or must retry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::commit::{EventRun, unknown_outcome};
use super::published::event_key;
use super::{DocumentSyncService, PublishEventsOutcome, node_to_peer, persist_mode};
use crate::error::{NetError, Result};
use crate::shard_manifest::lineage_root;
use ::irokle::{
    BoundEvent, Event as _, EventEnvelope, PeerId, ReplicationPolicy, Storage as _, TopicControl,
    TopicGenesis,
};
use aruna_core::admin_documents::AdminDocumentEvent;
use aruna_core::document::{
    DocumentEvent, DocumentNetEvent, DocumentSyncPublish, HeldDomains, SettledRow,
};
use aruna_core::id::NodeId;
use aruna_core::persistence::FjallPersistPolicy;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::telemetry::duration_ms;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;
use tracing::{debug, error, info, warn};

/// Documents one chunk of a publish locks and appends together at most.
const RUN_DOCUMENTS: usize = 256;
/// Payload bytes after which a run is appended.
const RUN_BYTES: usize = 8 << 20;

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
                    .unwrap_or_else(|| "Document sync topic not ready".to_string()),
            },
            Ok(outcome) => DocumentNetEvent::DocumentsPartiallyPublished {
                lineages: outcome.lineage_list(targets.len()),
                published_indices: outcome.published_indices,
                retry_indices: outcome.retry_indices,
                error: outcome
                    .retry_error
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
                let round = selection.round;
                let result = self.sync_topic(topic_id, selection).await;
                if let Err(error) = self.advance_cursor(topic_id, round) {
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
        if let Err(error) = self.sync_topics(topic_ids.clone(), &peers).await {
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

    async fn publish_events(
        &self,
        documents: Vec<DocumentSyncPublish>,
        peers: Vec<NodeId>,
        bounds: PublishBounds,
    ) -> Result<PublishEventsOutcome> {
        if documents.is_empty() {
            return Ok(PublishEventsOutcome::default());
        }
        let sync_peers = self.sync_peers(peers);
        self.allow_sync_peers(&sync_peers)?;
        let service = self.clone();
        let (outcome, found) = tokio::task::spawn_blocking(move || {
            service.publish_events_blocking(documents, &sync_peers, &bounds)
        })
        .await
        .map_err(|error| NetError::Bootstrap(error.to_string()))??;
        // With `SyncAll` each op this call appended was synced by its own commit. An op found from
        // an earlier process may still wait for a sync.
        if found || self.persist_policy == FjallPersistPolicy::Buffer {
            self.flush_database()?;
        }
        Ok(outcome)
    }

    /// Publishes the documents in their order; the flag tells whether an event was found that an
    /// earlier publish had appended.
    fn publish_events_blocking(
        &self,
        documents: Vec<DocumentSyncPublish>,
        sync_peers: &BTreeSet<PeerId>,
        (expected, rows): &PublishBounds,
    ) -> Result<(PublishEventsOutcome, bool)> {
        let publish_started = Instant::now();
        let document_count = documents.len();
        let mut progress = PublishProgress::default();
        let mut documents = documents.into_iter().enumerate();
        loop {
            let entries: Vec<PublishEntry> = (documents.by_ref().take(RUN_DOCUMENTS))
                .map(|(index, document)| {
                    let bound = expected.get(index).copied().flatten();
                    let row = rows.get(index).cloned().flatten();
                    self.publish_entry(document, (index, bound), row)
                })
                .collect();
            if entries.is_empty() {
                break;
            }
            // Held from the checks to the records, so no other publish appends an event between.
            let _locks = self.lock_topics(entries.iter().map(|entry| entry.place.topic_id));
            self.publish_entries(entries, sync_peers, &mut progress);
        }
        let PublishProgress {
            outcome,
            topics,
            appended,
            joined,
            found,
            ..
        } = progress;
        // Member fan-out for admin publishes without explicit peers: the drain
        // sync stage pushes only to record peers, so publishing fans out itself.
        if sync_peers.is_empty() {
            for topic_id in topics {
                self.net.schedule_topic_recheck(topic_id)?;
            }
        }
        let published_count = outcome.published_indices.len();
        info!(
            event = "pipeline.publish.summary",
            documents = document_count,
            published = published_count,
            retry = outcome.retry_indices.len(),
            existing = published_count.saturating_sub(appended),
            settled = outcome.settled.len(),
            joined,
            total_ms = duration_ms(publish_started.elapsed()),
            "Document sync publish batch breakdown"
        );
        Ok((outcome, found))
    }

    /// The entry of the document at `index`, with its event signed and encoded.
    fn publish_entry(
        &self,
        document: DocumentSyncPublish,
        (index, expected): (usize, Option<[u8; 32]>),
        row: Option<SettledRow>,
    ) -> PublishEntry {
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
        let topic_id = (event.target()).sync_topic_id(self.realm_id, &event.placement());
        let encoded = event_key(topic_id, &event).and_then(|key| {
            let envelope = EventEnvelope::encode_event(&event)
                .map_err(|error| NetError::Bootstrap(error.to_string()))?;
            Ok((key, envelope))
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
            match self.joining_event(&entry, &mut run, sync_peers, progress) {
                Some((key, event)) => run.push(entry, key, event),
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

    /// The event of `entry` with its key if it can join `run`: its topic stands ready on the lineage
    /// the entry is bound to, and it is new. What cannot be read is left to the entry's own append.
    fn joining_event(
        &self,
        entry: &PublishEntry,
        run: &mut PublishRun,
        sync_peers: &BTreeSet<PeerId>,
        progress: &PublishProgress,
    ) -> Option<(Vec<u8>, BoundEvent)> {
        let (key, envelope) = entry.event.as_ref().ok()?;
        let EntryPlace {
            topic_id, origin, ..
        } = entry.place;
        // Asked on a copy, since a waiting record holds more domains and the run comes before it.
        if progress.held.clone().waits(topic_id, origin) || run.events.keys.contains(key) {
            return None;
        }
        let ready = run.topics.entry(topic_id);
        let genesis = (*ready.or_insert_with(|| self.ready_genesis(entry, sync_peers)))?;
        let bound = bound_lineage(entry.expected, &progress.confirmed, topic_id);
        if bound.is_some_and(|bound| bound != lineage_root(&genesis)) {
            return None;
        }
        let actor_id = ::irokle::actor_id_for(topic_id, self.node.peer_id());
        let event = BoundEvent {
            topic_id,
            actor_id,
            event: envelope.clone(),
            genesis,
        };
        let published = self.published_op(topic_id, actor_id, key);
        matches!(published, Ok(None)).then(|| (key.clone(), event))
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
        (state.event_type_id == DocumentEvent::TYPE_ID && wanted.is_subset(&state.members))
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
            match self.commit_run(&run.events) {
                Ok(appended) => {
                    progress.joined += appended.ops.len();
                    let genesis = run.events.events.iter().map(|event| event.genesis);
                    let done = appended.settled.into_iter().zip(genesis);
                    for (entry, (settled, genesis)) in run.entries.iter().zip(done) {
                        progress.append(entry.place, lineage_root(&genesis), settled);
                    }
                    return;
                }
                Err(error) if unknown_outcome(&error) => {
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
        for (mut entry, row) in run.entries.into_iter().zip(run.events.rows) {
            entry.row = row;
            self.publish_alone(entry, sync_peers, progress);
        }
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
        let (place, (key, envelope)) = (entry.place, entry.event?);
        let topic_id = place.topic_id;
        let actor_id = ::irokle::actor_id_for(topic_id, self.node.peer_id());
        // A successor bound to a lineage appends only while its topic still has it.
        let bound = bound_lineage(entry.expected, &progress.confirmed, topic_id);
        // A repeated publish finds the op it became on the current lineage; a new one appends only
        // on the bound lineage, which Irokle checks inside its turn.
        if let Some(op) = self.published_op(topic_id, actor_id, &key)? {
            progress.found = true;
            let lineage = self.found_lineage(op, bound, &key)?;
            progress.confirm(place, lineage);
            return Ok(());
        }
        let may_create = (entry.allow_genesis, entry.may_create_topic);
        let genesis = self.prepare_topic(topic_id, sync_peers, (may_create, bound))?;
        let run = EventRun {
            events: vec![BoundEvent {
                topic_id,
                actor_id,
                event: envelope,
                genesis,
            }],
            keys: vec![key],
            rows: vec![entry.row],
        };
        let appended = self.commit_run(&run)?;
        let settled = appended.settled.first().is_some_and(|settled| *settled);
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
                if state.event_type_id != DocumentEvent::TYPE_ID {
                    return Err(NetError::Bootstrap(format!(
                        "Document sync topic {topic_id} has event type {}, expected {}",
                        state.event_type_id,
                        DocumentEvent::TYPE_ID
                    )));
                }
                let missing_peers = self
                    .eligible_peers(peers.iter().copied(), Some(topic_id))
                    .into_iter()
                    .filter(|peer| !state.members.contains(peer))
                    .collect::<Vec<_>>();
                if !missing_peers.is_empty() {
                    let actor_id = ::irokle::actor_id_for(topic_id, self.node.peer_id());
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

            let actor_id = ::irokle::actor_id_for(topic_id, self.node.peer_id());
            let genesis = TopicGenesis {
                event_type_id: DocumentEvent::TYPE_ID.to_string(),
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
type PublishBounds = (Vec<Option<[u8; 32]>>, Vec<Option<SettledRow>>);

/// One document of a publish with its event, ready to append.
struct PublishEntry {
    place: EntryPlace,
    allow_genesis: bool,
    may_create_topic: bool,
    /// The lineage the caller bound the event to.
    expected: Option<[u8; 32]>,
    /// The outbox row that goes with the commit of the event, and the placement of the event.
    row: Option<(SettledRow, PlacementRef)>,
    /// The key the published op is recorded under, and the encoded event.
    event: Result<(Vec<u8>, EventEnvelope)>,
}

/// Where an entry stands in the publish, and the domains whose order it keeps.
#[derive(Clone, Copy)]
struct EntryPlace {
    index: usize,
    topic_id: ::irokle::TopicId,
    /// The origin of an admin event.
    origin: Option<NodeId>,
}

/// Entries that share one append, with what each puts into its commit.
#[derive(Default)]
struct PublishRun {
    entries: Vec<PublishEntry>,
    events: EventRun,
    /// The genesis of each topic asked for, `None` where the topic is not ready.
    topics: BTreeMap<::irokle::TopicId, Option<::irokle::OpId>>,
    bytes: usize,
}

impl PublishRun {
    fn push(&mut self, mut entry: PublishEntry, key: Vec<u8>, event: BoundEvent) {
        self.bytes += event.event.payload.len();
        self.events.rows.push(entry.row.take());
        self.events.events.push(event);
        self.events.keys.push(key);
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
    /// Events this publish appended, and those of them that shared a commit.
    appended: usize,
    joined: usize,
    /// Whether an event was found that an earlier publish had appended.
    found: bool,
}

impl PublishProgress {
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
        reason.get_or_insert_with(|| error.to_string());
        self.held.hold(place.topic_id, place.origin);
    }
}
