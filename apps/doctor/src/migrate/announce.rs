//! Announces the documents of this node as the first events of their new history, so that a node that
//! joins or gets a shard later receives them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::compare::OpenShards;
use super::events::EventReader;
use super::rows::{Fate, NewRows, OldNode, RowError, Run, decode};
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentOutboxRecord,
    DocumentSyncRevision, DocumentTarget, ShardManifestEntry,
};
use aruna_core::git::{GitPackRecord, GitRecord, record_change};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    COMMIT_MESSAGE_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, DOCUMENT_LIFECYCLE_KEYSPACE,
    EVENT_LOG_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE, NODE_INFO_KEYSPACE, NODE_STATE_KEY,
    NODE_STATE_KEYSPACE, NODE_STATS_KEYSPACE, PENDING_PROJECTION_KEYSPACE, REALM_CONFIG_KEYSPACE,
    SHARD_MANIFEST_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_REVISION_KEYSPACE, VAULT_RETIRED_KEYSPACE,
    WATCH_INTEREST_KEYSPACE, WATCH_SUBSCRIPTIONS_KEYSPACE,
};
use aruna_core::metadata::{MetadataEventRecord, MetadataLifecycleRecord};
use aruna_core::placement::try_resolve_holders;
use aruna_core::repository::link::RepositoryLink;
use aruna_core::storage_entries::{
    document_event_key, document_lifecycle_key, lifecycle_revision_change, metadata_document_key,
    shard_manifest_key, sync_revision_key,
};
use aruna_core::structs::execution::notification_watch::{interest_node_id, parse_watch_key};
use aruna_core::structs::identity::node_state::PersistedNodeState;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::vault::{UserKeyRecord, VaultRevision};
use aruna_core::structs::persistent_id::{PersistentIdMapping, persistent_id_change};
use aruna_core::structs::placement::policy::document::{
    PlacementPolicyDocument, placement_policy_change,
};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::node_info::NodeInfoDocument;
use aruna_core::structs::storage::usage::{usage_group_id, usage_node_id};
use aruna_core::sync_checks::{
    check_vault_record, validate_link, validate_node_upsert, validate_pid_mapping,
    validate_policy_document, validate_usage_upsert, validate_watch_delete,
    validate_watch_interest, validate_watch_upsert,
};
use aruna_ops_identity::sync::outbox::record::{new_identified_record, outbox_write_entry};
use commonstorage::backup::BackupError;
use std::collections::BTreeMap;
use ulid::Ulid;

/// The number of a delete among the stored forms of a document lifecycle.
const DELETE_VARIANT: u32 = 1;

/// Writes an outbox row for each document this node announces, after all other rows were moved.
pub(super) fn announce_documents(run: &mut Run<'_>) -> Result<(), BackupError> {
    let mut announcer = match Announcer::new(run) {
        Ok(Some(announcer)) => announcer,
        Ok(None) => return Ok(()),
        Err(RowError::Stopped(error)) => return Err(error),
        Err(RowError::Unreadable(reason)) => {
            let problem = format!("cannot announce the documents of this node: {reason}");
            run.problems.push(problem);
            return Ok(());
        }
    };
    // Their barriers count events of the old history, which the new one reaches late or never.
    let changes = announcer.config.placement_transitions.iter();
    let changes = changes.filter(|change| !change.is_terminal()).count();
    if changes > 0 {
        run.problems.push(format!(
            "{changes} placement changes are not finished. Start all nodes of the old release \
             again, and wait until they are, or abort them"
        ));
    }
    announcer.announce_events(run)?;
    announcer.read_rows(run, SHARD_MANIFEST_KEYSPACE, Announcer::announce_listed)?;
    announcer.read_rows(run, SYNC_REVISION_KEYSPACE, Announcer::announce_watch)?;
    for name in [
        NODE_STATS_KEYSPACE,
        NODE_INFO_KEYSPACE,
        WATCH_INTEREST_KEYSPACE,
    ] {
        announcer.read_rows(run, name, |announcer, new, key, value| {
            announcer.announce_own(new, (name, key), value)
        })?;
    }
    announcer.report(run);
    Ok(())
}

/// Drops the old outbox rows, whose documents are announced anyway. A change that no announcement
/// holds stops the migration.
pub(super) fn renew_outbox(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let old = run.old;
    // The other keyspace only names the rows of revoked tokens.
    let is_outbox = name == SYNC_OUTBOX_KEYSPACE;
    let (mut rights, mut strays) = (0_u64, 0_u64);
    run.each_row(name, |_, _, value| {
        if !is_outbox {
            return Ok(Fate::Dropped);
        }
        let record: DocumentOutboxRecord = decode(value)?;
        match &record.event {
            DocumentOutboxEvent::AdminOperation { .. } => rights += 1,
            DocumentOutboxEvent::Upsert { change, .. } | DocumentOutboxEvent::Delete { change } => {
                strays += u64::from(!is_stored(old, &record.target, change)?);
            }
        }
        Ok(Fate::Dropped)
    })?;
    for (count, what) in [
        (rights, "of rights, groups, users or settings did not reach"),
        (strays, "of documents that this node lacks did not reach"),
    ] {
        if count > 0 {
            run.problems.push(format!(
                "{count} changes {what} the other nodes. Start all nodes of the old release again \
                 and wait until the keyspace {name} is empty"
            ));
        }
    }
    Ok(())
}

/// Keeps the entries of the shard manifest, except those of vault saves that a later one replaced.
/// Their rows are gone, so no later holder could ever enter them.
pub(super) fn keep_listed(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let old = run.old;
    run.each_row(name, |new, key, value| {
        let entry: ShardManifestEntry = decode(value)?;
        if is_retired(old, &entry.target)? {
            return Ok(Fate::Dropped);
        }
        new.write(name, key, value)?;
        Ok(Fate::Kept)
    })
}

/// Decides what this node announces, and writes it.
struct Announcer<'a> {
    old: &'a OldNode,
    node: NodeId,
    realm: RealmId,
    config: RealmConfigDocument,
    open: Option<&'a OpenShards>,
    /// The holders of each shard that was asked for, by strategy and number.
    holders: BTreeMap<(Ulid, u32), Vec<NodeId>>,
    /// How many documents of each kind it announced.
    counts: BTreeMap<&'static str, u64>,
    /// The documents of a kind that only one node may announce, which cannot do it any more.
    lost: BTreeMap<(&'static str, NodeId), Vec<String>>,
    /// How many documents of the event log the shard manifest lacked.
    unlisted: u64,
    /// How many documents belong to shards that this node does not hold.
    left: u64,
    /// The documents whose events cannot be announced, with the reason.
    refused: Vec<String>,
    /// How many documents have a newer change than the shard manifest names.
    lagging: u64,
}

impl<'a> Announcer<'a> {
    /// Nothing for a node without a realm.
    fn new(run: &Run<'a>) -> Result<Option<Self>, RowError> {
        let old = run.old;
        let Some(state) = old.get(NODE_STATE_KEYSPACE, NODE_STATE_KEY)? else {
            return Ok(None);
        };
        let state: PersistedNodeState = decode(&state)?;
        let realm = state.realm_id;
        let Some(config) = old.get(REALM_CONFIG_KEYSPACE, realm.as_bytes())? else {
            return Ok(None);
        };
        Ok(Some(Self {
            old,
            node: iroh::SecretKey::from_bytes(&state.net_secret_key).public(),
            realm,
            config: decode(&config)?,
            open: run.open_shards,
            holders: BTreeMap::new(),
            counts: BTreeMap::new(),
            lost: BTreeMap::new(),
            refused: Vec::new(),
            unlisted: 0,
            left: 0,
            lagging: 0,
        }))
    }

    /// Gives each old row of `name` to `visit`. An unreadable one stops the migration at its end.
    fn read_rows(
        &mut self,
        run: &mut Run<'_>,
        name: &str,
        mut visit: impl FnMut(&mut Self, &mut NewRows, &[u8], &[u8]) -> Result<(), RowError>,
    ) -> Result<(), BackupError> {
        let (mut count, mut first) = (0_u64, None);
        for row in self.old.rows(name)? {
            let (key, value) = row?;
            match visit(self, &mut run.new, &key, &value) {
                Ok(()) => {}
                Err(RowError::Stopped(error)) => return Err(error),
                Err(RowError::Unreadable(reason)) => {
                    count += 1;
                    first.get_or_insert_with(|| format!("{}: {reason}", hex::encode(&key)));
                }
            }
        }
        if let Some(first) = first {
            run.problems.push(format!(
                "{count} rows of the keyspace {name} cannot be announced, the first one is {first}"
            ));
        }
        Ok(())
    }

    /// Announces the events of the live documents. Those of one document follow each other in the log.
    fn announce_events(&mut self, run: &mut Run<'_>) -> Result<(), BackupError> {
        let mut reader = EventReader::new(self.old);
        let mut events: Vec<MetadataEventRecord> = Vec::new();
        self.read_rows(run, EVENT_LOG_KEYSPACE, |announcer, new, key, value| {
            let event = reader.read(key, value)?;
            let last = events.last().map(|last| last.record.document_id);
            if last.is_some_and(|last| last != event.record.document_id) {
                announcer.announce_document(new, std::mem::take(&mut events))?;
            }
            events.push(event);
            Ok(())
        })?;
        match self.announce_document(&mut run.new, events) {
            Err(RowError::Stopped(error)) => Err(error),
            _ => Ok(()),
        }
    }

    /// Announces the `events` of one document, or notes why it cannot.
    fn announce_document(
        &mut self,
        new: &mut NewRows,
        events: Vec<MetadataEventRecord>,
    ) -> Result<(), RowError> {
        let Some(document_id) = events.first().map(|event| event.record.document_id) else {
            return Ok(());
        };
        match self.tell_events(new, document_id, events) {
            Err(RowError::Unreadable(reason)) => {
                self.refused.push(format!("{document_id} ({reason})"));
                Ok(())
            }
            told => told,
        }
    }

    /// Every holder announces a create: only then it stands before each later change in the history
    /// of that node, and a reader that meets a change too far before its create never gets past it.
    fn tell_events(
        &mut self,
        new: &mut NewRows,
        document_id: Ulid,
        mut events: Vec<MetadataEventRecord>,
    ) -> Result<(), RowError> {
        // The clock of the node that made a change may have been behind that of the create.
        events.sort_by_key(|event| (!event.is_create(), event.event_id));
        let create = events.first().filter(|event| event.is_create());
        let create = create.ok_or_else(|| RowError::unreadable("it has no create"))?;
        let (create_id, placement) = (create.event_id, create.record.placement);
        let is_deleted = self.deletion(document_id)?.is_some();
        let entered = metadata_document_key(document_id);
        if is_deleted && self.old.get(DOCUMENT_INDEX_KEYSPACE, &entered)?.is_some() {
            return Err(RowError::unreadable(
                "it is deleted, and a later change brought it back. Delete it again with the old \
                 release",
            ));
        }
        let mut newest: Option<DocumentSyncRevision> = None;
        let mut last_id: Option<Ulid> = None;
        for event in events {
            let (event_id, author) = (event.event_id, event.node_id);
            let (kind, announces) = match event.is_create() {
                true => ("creates", self.holds(&placement)?),
                false => ("changes", self.announces(author, &placement)?),
            };
            let message = document_event_key(document_id, event_id);
            let message = self.old.get(COMMIT_MESSAGE_KEYSPACE, &message)?;
            let message = message.map(|message| decode(&message)).transpose()?;
            let lifecycle = MetadataLifecycleRecord::for_event(event, message);
            let change = lifecycle_revision_change(&lifecycle, self.node, placement);
            newest = newest.max(Some(change.current));
            if is_deleted || !announces {
                continue;
            }
            // The node publishes its outbox in the order of these ids.
            let outbox_id = match last_id {
                Some(last) if last >= event_id => last.increment().unwrap_or_else(|next| next),
                _ => event_id,
            };
            last_id = Some(outbox_id);
            let target = DocumentTarget::MetadataDocumentLifecycle { document_id };
            let bytes = postcard::to_allocvec(&lifecycle)?;
            let event = DocumentOutboxEvent::Upsert { bytes, change };
            self.write(new, (kind, outbox_id), target, event)?;
        }
        let waiting = document_event_key(document_id, create_id);
        match newest.filter(|_| !is_deleted) {
            Some(newest) => self.check_listed(new, (document_id, placement), newest, &waiting),
            None => Ok(()),
        }
    }

    /// Looks a live document up in the shard manifest, which every later holder has to reach, and
    /// enters it there if it is older than the manifest.
    fn check_listed(
        &mut self,
        new: &mut NewRows,
        (document_id, placement): (Ulid, PlacementRef),
        revision: DocumentSyncRevision,
        waiting: &[u8],
    ) -> Result<(), RowError> {
        let target = DocumentTarget::MetadataDocumentLifecycle { document_id };
        let key = shard_manifest_key(&placement, &target);
        if let Some(listed) = self.old.get(SHARD_MANIFEST_KEYSPACE, &key)? {
            let listed = decode::<ShardManifestEntry>(&listed)?.revision;
            self.lagging += u64::from(listed != revision);
            return Ok(());
        }
        // The node lists a document when it enters it, and does the open ones at its next start.
        let waits = self
            .old
            .get(PENDING_PROJECTION_KEYSPACE, waiting)?
            .is_some();
        if !waits && self.holds(&placement)? {
            let entry = postcard::to_allocvec(&ShardManifestEntry { target, revision })?;
            new.write(SHARD_MANIFEST_KEYSPACE, &key, &entry)?;
            self.unlisted += 1;
        }
        Ok(())
    }

    /// The stored lifecycle of a deleted document. That of a live one still has its old form.
    fn deletion(&self, document_id: Ulid) -> Result<Option<Vec<u8>>, RowError> {
        let key = document_lifecycle_key(document_id);
        let Some(value) = self.old.get(DOCUMENT_LIFECYCLE_KEYSPACE, &key)? else {
            return Ok(None);
        };
        let (variant, _) = postcard::take_from_bytes::<u32>(&value)?;
        if variant != DELETE_VARIANT {
            return Ok(None);
        }
        let lifecycle: MetadataLifecycleRecord = decode(&value)?;
        match lifecycle.document_id() == document_id {
            true => Ok(Some(value.to_vec())),
            false => Err(RowError::unreadable("its deletion names another document")),
        }
    }

    /// Whether this node announces a document of `author` that every holder may announce.
    fn announces(&mut self, author: NodeId, placement: &PlacementRef) -> Result<bool, RowError> {
        // Without a list nobody compared the holders, and any of them may lack something.
        let is_open = (self.open).is_none_or(|open| open.shards.contains(placement));
        let node = self.node;
        let holders = self.holders(placement)?;
        Ok(holders.contains(&node) && (is_open || author == node || !holders.contains(&author)))
    }

    fn holds(&mut self, placement: &PlacementRef) -> Result<bool, RowError> {
        let node = self.node;
        Ok(self.holders(placement)?.contains(&node))
    }

    fn holders(&mut self, placement: &PlacementRef) -> Result<&[NodeId], RowError> {
        let shard = (placement.strategy_id, placement.shard);
        if !self.holders.contains_key(&shard) {
            let holders = try_resolve_holders(&self.config, placement);
            let holders = holders.map_err(RowError::unreadable)?;
            self.holders.insert(shard, holders);
        }
        Ok(self.holders.get(&shard).map_or(&[], Vec::as_slice))
    }

    fn lose(&mut self, lost: (&'static str, NodeId), target: &DocumentTarget) {
        let documents = self.lost.entry(lost).or_default();
        documents.push(name_of(target));
    }

    /// Writes the outbox row of one document. The node looks for its peers when it publishes it.
    fn write(
        &mut self,
        new: &mut NewRows,
        (kind, outbox_id): (&'static str, Ulid),
        target: DocumentTarget,
        event: DocumentOutboxEvent,
    ) -> Result<(), RowError> {
        let (peers, nil) = (Vec::new(), PlacementRef::NIL);
        let record = new_identified_record(outbox_id, self.node, target, peers, event, nil, false);
        new.write_entry(outbox_write_entry(&record)?)?;
        *self.counts.entry(kind).or_default() += 1;
        Ok(())
    }

    fn report(self, run: &mut Run<'_>) {
        let total: u64 = self.counts.values().sum();
        let counts = self.counts.iter();
        let counts: Vec<_> = counts
            .map(|(kind, count)| format!("{count} {kind}"))
            .collect();
        run.notes.push(format!(
            "after its start the node announces {total} documents to the others: {}",
            counts.join(", ")
        ));
        for (count, what) in [
            (
                self.lagging,
                "have a newer change than the shard manifest names",
            ),
            (
                self.unlisted,
                "were missing in the shard manifest and are entered now",
            ),
            (
                self.left,
                "belong to shards that this node does not hold by its settings. It keeps them and \
                 announces none, since only a holder may",
            ),
        ] {
            if count > 0 {
                run.notes.push(format!("{count} documents {what}"));
            }
        }
        if !self.refused.is_empty() {
            run.problems.push(format!(
                "{} documents cannot be announced: {}",
                self.refused.len(),
                self.refused.join(", ")
            ));
        }
        for ((kind, author), documents) in self.lost {
            run.notes.push(format!(
                "{} {kind} stay on the nodes that have them, and no node that joins later gets \
                 them: only the node {author} may announce them, and it is not in the realm or \
                 does not hold them any more: {}",
                documents.len(),
                documents.join(", ")
            ));
        }
    }
}

