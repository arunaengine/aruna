//! Announces the documents of this node as the first events of their new history, so that a node
//! that joins or gets a shard later receives them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::admin_events::{OldOutboxEvent, OldOutboxRecord};
use super::compare::OpenShards;
use super::earlier_rows::read_facts;
use super::events::EventReader;
use super::release::Release;
use super::rows::{Fate, NewRows, OldNode, RowError, Run, decode};
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentSyncRevision, DocumentTarget,
    ShardManifestEntry,
};
use aruna_core::git::{GitPackRecord, GitRecord, record_change};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    COMMIT_MESSAGE_KEYSPACE, DEAD_LETTER_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, DOCUMENT_JOB_KEYSPACE,
    DOCUMENT_LIFECYCLE_KEYSPACE, DOCUMENT_STATE_KEYSPACE, EVENT_LOG_KEYSPACE,
    GRAPH_LIFECYCLE_KEYSPACE, NODE_INFO_KEYSPACE, NODE_STATE_KEY, NODE_STATE_KEYSPACE,
    NODE_STATS_KEYSPACE, PENDING_PROJECTION_KEYSPACE, REALM_CONFIG_KEYSPACE,
    SHARD_MANIFEST_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_REVISION_KEYSPACE, VAULT_RETIRED_KEYSPACE,
    WATCH_INTEREST_KEYSPACE, WATCH_SUBSCRIPTIONS_KEYSPACE,
};
use aruna_core::metadata::{MetadataEventRecord, MetadataLifecycleRecord, RAW_BYTES_LIMIT};
use aruna_core::placement::try_resolve_holders;
use aruna_core::repository::link::RepositoryLink;
use aruna_core::storage_entries::{
    document_event_key, document_lifecycle_key, lifecycle_revision_change, metadata_document_key,
    reducer_state_key, shard_manifest_key, sync_revision_key,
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
use aruna_ops_identity::migrated::part::OpenCause;
use aruna_ops_identity::migrated::registers::{
    REGISTER_SPACES, RegisterWrite, counting_writes, writer_view,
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
             again and keep them running until GET /api/v1/system/realm/placement counts no active \
             transition. That release has no way to abort one"
        ));
    }
    // Until its report a former holder may be the only one with a change, and it announces none.
    let node = announcer.node;
    let owed = announcer.config.placement_transitions.iter().map(|change| {
        let moved = change.completed.iter().map(|entry| entry.bucket);
        moved
            .filter(|bucket| change.departing_holders(*bucket).contains(&node))
            .filter(|bucket| !change.drain_reported(*bucket, node))
            .count()
    });
    let owed: usize = owed.sum();
    if owed > 0 {
        run.problems.push(format!(
            "{owed} shards moved away from this node, and it has not reported yet that it sent all \
             their changes. Start all nodes of the old release again and keep them running. The \
             report comes on its own, at the earliest an hour after the end of the move"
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
    announcer.announce_registers(run)?;
    announcer.report(run);
    Ok(())
}

/// Drops the old outbox rows. Their documents are announced anyway, and their changes of rights are
/// listed for the decision over the realm. A change that neither of both gets stops the migration.
pub(super) fn renew_outbox(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let old = run.old;
    // The other keyspace only names the rows of revoked tokens.
    let is_outbox = name == SYNC_OUTBOX_KEYSPACE;
    let (mut open, mut lost, mut strays) = (Vec::new(), Vec::new(), 0_u64);
    run.each_row(name, |_, _, value| {
        if !is_outbox {
            return Ok(Fate::Dropped);
        }
        let record: OldOutboxRecord = decode(value)?;
        match &record.event {
            OldOutboxEvent::AdminOperation { event, .. } => {
                let changes = if event.is_held(old)? {
                    &mut open
                } else {
                    &mut lost
                };
                changes.push(event.open(OpenCause::Unsent));
            }
            OldOutboxEvent::Upsert { bytes, change } if is_register(&record.target) => {
                let (space, key) = (
                    record.target.storage_keyspace(),
                    record.target.storage_key(),
                );
                let is_whole = old.get(space, &key)?.as_deref() == Some(&bytes[..]);
                strays += u64::from(!is_whole || !is_stored(old, &record.target, change)?);
            }
            OldOutboxEvent::Upsert { change, .. } | OldOutboxEvent::Delete { change } => {
                strays += u64::from(!is_stored(old, &record.target, change)?);
            }
        }
        Ok(Fate::Dropped)
    })?;
    run.open_changes.extend(open);
    let lost = lost.iter().map(|change| {
        format!(
            "The change {} of {}, number {} of node {}, did not reach",
            change.kind,
            rights_name(&change.target),
            change.sequence,
            change.node_id
        )
    });
    let strays = (strays > 0)
        .then(|| format!("{strays} changes of documents that this node lacks did not reach"));
    run.problems.extend(lost.chain(strays).map(|what| {
        format!(
            "{what} the other nodes. Start all nodes of the old release again and wait until the \
             keyspace {name} is empty"
        )
    }));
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
    /// How many deletions it announces though nobody looked whether another node has the dataset.
    unseen: u64,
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
            unseen: 0,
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

    /// Announces the events of the live documents. Those of one document stand together in the log.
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
        if let Err(RowError::Stopped(error)) = self.announce_document(&mut run.new, events) {
            return Err(error);
        }
        for (document_id, placement) in reader.stateless {
            let deletion = self.deletion(document_id);
            let is_deleted = deletion.map_err(std::io::Error::other)?.is_some();
            if !is_deleted && self.holds(&placement).map_err(std::io::Error::other)? {
                self.refused.push(format!(
                    "{document_id} (it has no graph, so an edit from before release \
                     3.0.0-alpha.134 would get lost)"
                ));
            }
        }
        Ok(())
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
    /// The graphs of two holders may differ, so only one tells the graph that an old edit stands for.
    fn tell_events(
        &mut self,
        new: &mut NewRows,
        document_id: Ulid,
        mut events: Vec<MetadataEventRecord>,
    ) -> Result<(), RowError> {
        // The clock of the node that made a change may have been behind that of the create.
        events.sort_by_key(|event| (!event.is_create(), !event.restates(), event.event_id));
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
        if let Some(restated) = events.iter().find(|event| event.restates())
            && !is_deleted
            && self.holds(&placement)?
        {
            self.check_restated(restated, &events)?;
        }
        let mut newest: Option<DocumentSyncRevision> = None;
        let mut last_id: Option<Ulid> = None;
        for event in events {
            let (event_id, author) = (event.event_id, event.node_id);
            let (kind, announces) = match event.is_create() {
                true => ("creates", self.holds(&placement)?),
                false if event.restates() => ("changes", self.leads(&placement)?),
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

    /// Refuses an old edit whose graph cannot stand for it on the other nodes.
    fn check_restated(
        &mut self,
        restated: &MetadataEventRecord,
        events: &[MetadataEventRecord],
    ) -> Result<(), RowError> {
        // Two nodes may each count themselves as the only holder, so this asks for the realm.
        let is_alone = self.open.is_none() && self.config.sync_eligible_nodes()?.len() <= 1;
        if self.is_open(&restated.record.placement) && !is_alone {
            return Err(RowError::unreadable(
                "it has an edit from before release 3.0.0-alpha.134, and its holders were not \
                 compared or disagree. Compare the files of all nodes first",
            ));
        }
        // The entry shows a change before its graph has it, and that graph may hold older words.
        for event in events {
            let key = document_event_key(event.record.document_id, event.event_id);
            for space in [
                PENDING_PROJECTION_KEYSPACE,
                DOCUMENT_JOB_KEYSPACE,
                DEAD_LETTER_KEYSPACE,
            ] {
                if self.old.get(space, &key)?.is_some() {
                    return Err(RowError::unreadable(
                        "it has an edit from before release 3.0.0-alpha.134, and its graph lacks \
                         a later one. Start all nodes of the old release again until it went through",
                    ));
                }
            }
        }
        // The signed event around it, with a commit message, has to fit into the same frame.
        let room = RAW_BYTES_LIMIT - 64 * 1024;
        if postcard::experimental::serialized_size(restated)? as u64 > room {
            return Err(RowError::unreadable(
                "it has an edit from before release 3.0.0-alpha.134, and its graph is too large \
                 to be sent to the other nodes",
            ));
        }
        Ok(())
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

    /// Announces a document that the shard manifest names, except the events of live documents.
    fn announce_listed(
        &mut self,
        new: &mut NewRows,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), RowError> {
        let ShardManifestEntry { target, revision } = decode(value)?;
        let placement = listed_placement(key).ok_or_else(|| RowError::unreadable("a short key"))?;
        if key != shard_manifest_key(&placement, &target).as_ref() {
            return Err(RowError::unreadable("its key names another document"));
        }
        if is_retired(self.old, &target)? {
            return Ok(());
        }
        if !self.holds(&placement)? {
            self.left += 1;
            return Ok(());
        }
        let Some((kind, change, bytes)) = self.listed_event(&target, revision, placement)? else {
            return Ok(());
        };
        if change.current != revision || change.placement != placement {
            return Err(RowError::unreadable("its document has another revision"));
        }
        let author = revision.actor;
        let announces = match target {
            // Receivers take these from nobody but their author.
            DocumentTarget::PersistentIdMapping { .. }
            | DocumentTarget::RepositoryLink { .. }
            | DocumentTarget::PlacementPolicy { .. } => {
                let has_author = self.holders(&placement)?.contains(&author);
                if !has_author {
                    self.lose((kind, author), &target);
                }
                has_author && author == self.node
            }
            _ => self.announces(author, &placement)?,
        };
        if !announces {
            return Ok(());
        }
        // An old deletion ends its dataset on all nodes, also where people still read it.
        let is_deletion = matches!(target, DocumentTarget::MetadataDocumentLifecycle { .. });
        if is_deletion && self.open.is_none() && self.config.sync_eligible_nodes()?.len() > 1 {
            self.unseen += 1;
        }
        let event = match bytes {
            Some(bytes) => DocumentOutboxEvent::Upsert { bytes, change },
            None => DocumentOutboxEvent::Delete { change },
        };
        self.write(new, (kind, revision.event_id), target, event)
    }

    /// The kind, change and content of a listed document, checked as every receiver checks them.
    fn listed_event(
        &self,
        target: &DocumentTarget,
        revision: DocumentSyncRevision,
        placement: PlacementRef,
    ) -> Result<Option<ListedEvent>, RowError> {
        if let DocumentTarget::MetadataDocumentLifecycle { document_id } = target {
            let change = DocumentChange {
                base: None,
                current: revision,
                kind: DocumentChangeKind::Delete,
                placement,
            };
            let deletion = self.deletion(*document_id)?;
            return Ok(deletion.map(|bytes| ("deletions", change, Some(bytes))));
        }
        let stored = (self.old).get(target.storage_keyspace(), &target.storage_key())?;
        let Some(bytes) = stored else {
            // Only a removed link has no row. Its revision says that it was removed.
            let change = (self.old).get(SYNC_REVISION_KEYSPACE, &sync_revision_key(target))?;
            let change = change.ok_or_else(|| RowError::unreadable("its document has no row"))?;
            let change: DocumentChange = decode(&change)?;
            validate_link(target, None, &change).map_err(RowError::unreadable)?;
            return Ok(Some(("removed links", change, None)));
        };
        let (kind, change) = listed_change(target, &bytes, (self.realm, placement))?;
        Ok(Some((kind, change, Some(bytes.to_vec()))))
    }

    /// Announces a watch or its removal, which only the node that wrote it may do.
    fn announce_watch(
        &mut self,
        new: &mut NewRows,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), RowError> {
        let watch = key.strip_prefix(WATCH_SUBSCRIPTIONS_KEYSPACE.as_bytes());
        let Some(watch) = watch.and_then(|watch| watch.strip_prefix(&[0])) else {
            return Ok(());
        };
        let (owner, watch_id) = parse_watch_key(watch)?;
        let target = DocumentTarget::WatchSubscription { owner, watch_id };
        let change: DocumentChange = decode(value)?;
        let event = match change.kind {
            DocumentChangeKind::Upsert => {
                let bytes = self.old.get(WATCH_SUBSCRIPTIONS_KEYSPACE, watch)?;
                let bytes = bytes.ok_or_else(|| RowError::unreadable("its watch has no row"))?;
                let bytes = bytes.to_vec();
                validate_watch_upsert(&target, &bytes, &change).map_err(RowError::unreadable)?;
                DocumentOutboxEvent::Upsert { bytes, change }
            }
            DocumentChangeKind::Delete => {
                validate_watch_delete(&target, &change).map_err(RowError::unreadable)?;
                DocumentOutboxEvent::Delete { change }
            }
        };
        let author = change.current.actor;
        if author == self.node {
            return self.write(new, ("watches", change.current.event_id), target, event);
        }
        if !(self.config.node_kind(&author)).is_some_and(|kind| kind.is_sync_eligible()) {
            self.lose(("watches", author), &target);
        }
        Ok(())
    }

    /// Announces what this node tells of itself, since a start alone publishes none of it again.
    fn announce_own(
        &mut self,
        new: &mut NewRows,
        (name, key): (&str, &[u8]),
        value: &[u8],
    ) -> Result<(), RowError> {
        let (realm_id, node_id) = (self.realm, self.node);
        let facts = self.old.get(NODE_INFO_KEYSPACE, node_id.as_bytes())?;
        let facts = facts.map(|facts| read_facts(&facts)).transpose()?;
        let own = facts.as_ref().map(NodeInfoDocument::to_bytes).transpose()?;
        let is_own = name == NODE_INFO_KEYSPACE && key == node_id.as_bytes();
        let value = own.as_deref().filter(|_| is_own).unwrap_or(value);
        let (target, checked) = match name {
            NODE_STATS_KEYSPACE if usage_node_id(key) == Some(node_id) => {
                let group_id = usage_group_id(key);
                let target = DocumentTarget::NodeUsage {
                    realm_id,
                    node_id,
                    group_id,
                };
                let checked = validate_usage_upsert(&target, value);
                (target, checked)
            }
            NODE_INFO_KEYSPACE if is_own => {
                let target = DocumentTarget::NodeInfo { realm_id, node_id };
                let checked = validate_node_upsert(&target, value).map(|_| ());
                (target, checked)
            }
            WATCH_INTEREST_KEYSPACE if interest_node_id(key) == Some(node_id) => {
                let target = DocumentTarget::WatchInterest { realm_id, node_id };
                let checked = validate_watch_interest(&target, value);
                (target, checked)
            }
            _ => return Ok(()),
        };
        checked.map_err(RowError::unreadable)?;
        if target.storage_key().as_ref() != key {
            return Err(RowError::unreadable("its key names another realm"));
        }
        // As old as the last word of this node, so that all it publishes later comes after it.
        let made_ms = facts.map_or(0, |facts| facts.updated_at_ms);
        let hash = blake3::hash(&[name.as_bytes(), key, value].concat());
        let hash = (hash.as_bytes().first_chunk()).map_or(0, |hash| u128::from_be_bytes(*hash));
        let event_id = Ulid::from_parts(made_ms, hash);
        let change = DocumentChange {
            base: None,
            current: DocumentSyncRevision {
                generation: made_ms,
                event_id,
                actor: node_id,
                updated_at_ms: made_ms,
            },
            kind: DocumentChangeKind::Upsert,
            placement: PlacementRef::NIL,
        };
        let bytes = value.to_vec();
        let event = DocumentOutboxEvent::Upsert { bytes, change };
        self.write(new, ("facts about this node", event_id), target, event)
    }

    /// Announces the writes of secrets and notification settings that this node made and that count.
    /// An older one stays here: a node that joins later would show it until the newer one arrives.
    fn announce_registers(&mut self, run: &mut Run<'_>) -> Result<(), BackupError> {
        if self.old.release == Release::Alpha159 {
            return Ok(());
        }
        let mut writes = Vec::new();
        for space in REGISTER_SPACES {
            self.read_rows(run, space, |announcer, _, _, value| {
                let old = announcer.old;
                let write = RegisterWrite::read(announcer.realm, (space, value), |key| {
                    let row = old.get(SYNC_REVISION_KEYSPACE, key)?;
                    Ok::<_, RowError>(row.map(|row| row.to_vec()))
                });
                writes.push(write?);
                Ok(())
            })?;
        }
        let state = reducer_state_key(&AdminDocumentTarget::RealmConfig {
            realm_id: self.realm,
        });
        let state = self.old.get(DOCUMENT_STATE_KEYSPACE, &state)?;
        // Its own step tells an unreadable state.
        let state = state.and_then(|state| decode(&state).ok());
        let view = state.as_ref().map(writer_view).unwrap_or_default();
        for write in counting_writes(&writes, &view).into_values().flatten() {
            let (target, change) = (&write.target, write.change);
            let own = change.filter(|change| change.current.actor == self.node);
            let bytes = self
                .old
                .get(target.storage_keyspace(), &target.storage_key())?;
            if let (Some(change), Some(bytes)) = (own, bytes) {
                let bytes = bytes.to_vec();
                let event = DocumentOutboxEvent::Upsert { bytes, change };
                let told = ("secrets and settings", change.current.event_id);
                self.write(&mut run.new, told, target.clone(), event)
                    .map_err(std::io::Error::other)?;
            }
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
        let is_open = self.is_open(placement);
        let node = self.node;
        let holders = self.holders(placement)?;
        Ok(holders.contains(&node) && (is_open || author == node || !holders.contains(&author)))
    }

    /// Whether this node tells for all holders. The nodes agree about who they are, and the smallest
    /// id does not depend on their order.
    fn leads(&mut self, placement: &PlacementRef) -> Result<bool, RowError> {
        let node = self.node;
        Ok(self.holders(placement)?.iter().min() == Some(&node))
    }

    /// Whether nobody compared the holders of the shard, or they disagree about who they are.
    fn is_open(&self, placement: &PlacementRef) -> bool {
        (self.open).is_none_or(|open| open.shards.contains(placement))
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
        run.unseen = self.unseen;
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

/// The ids by which an operator finds a document that only its author may announce.
fn name_of(target: &DocumentTarget) -> String {
    match target {
        DocumentTarget::PersistentIdMapping { document_id } => document_id.to_string(),
        DocumentTarget::PlacementPolicy { policy_id } => policy_id.to_string(),
        DocumentTarget::RepositoryLink {
            document_id,
            link_id,
        } => format!("{link_id} of document {document_id}"),
        DocumentTarget::WatchSubscription { owner, watch_id } => {
            format!("{watch_id} of user {owner}")
        }
        _ => format!("{target:?}"),
    }
}

/// The document of a change of rights, by the id that an operator knows.
fn rights_name(target: &AdminDocumentTarget) -> String {
    match target {
        AdminDocumentTarget::Group { group_id } => format!("group {group_id}"),
        AdminDocumentTarget::User { user_id } => format!("user {user_id}"),
        AdminDocumentTarget::Realm { .. } => "the rights of the realm".to_string(),
        AdminDocumentTarget::RealmConfig { .. } => "the settings of the realm".to_string(),
        AdminDocumentTarget::Distribution { set_id, .. } => format!("distributed bucket {set_id}"),
    }
}

/// The kind of a document, its change, and its content unless it was removed.
type ListedEvent = (&'static str, DocumentChange, Option<Vec<u8>>);

/// The change that a stored document derives, after the checks of a receiver.
fn listed_change(
    target: &DocumentTarget,
    bytes: &[u8],
    (realm, placement): (RealmId, PlacementRef),
) -> Result<(&'static str, DocumentChange), RowError> {
    let (kind, change, checked) = match target {
        DocumentTarget::PersistentIdMapping { document_id } => {
            let mapping: PersistentIdMapping = decode(bytes)?;
            let change = persistent_id_change(&mapping, placement);
            let checked = validate_pid_mapping(*document_id, &mapping, &change);
            ("persistent ids", change, checked)
        }
        DocumentTarget::PlacementPolicy { policy_id } => {
            let policy: PlacementPolicyDocument = decode(bytes)?;
            let change = placement_policy_change(&policy, placement);
            let checked = validate_policy_document(*policy_id, realm, &policy, &change);
            ("placement policies", change, checked)
        }
        DocumentTarget::RepositoryLink { .. } => {
            let change = decode::<RepositoryLink>(bytes)?.sync_change(placement);
            let checked = validate_link(target, Some(bytes), &change);
            ("repository links", change, checked)
        }
        DocumentTarget::GitRecord {
            document_id,
            event_id,
        } => {
            let record: GitRecord = decode(bytes)?;
            let is_named = (record.document_id, record.event_id) == (*document_id, *event_id);
            let fits = is_named && record.realm_id == realm && record.validate();
            ("Git records", record_change(&record), fitting(fits))
        }
        DocumentTarget::GitPack {
            document_id,
            sha256,
        } => {
            let pack: GitPackRecord = decode(bytes)?;
            let fits = pack.document_id == *document_id && pack.valid(sha256);
            ("Git packs", pack.change(), fitting(fits))
        }
        DocumentTarget::VaultRevision { .. } | DocumentTarget::UserKey { .. } => {
            let (kind, change) = match target {
                DocumentTarget::UserKey { .. } => {
                    ("user keys", decode::<UserKeyRecord>(bytes)?.sync_change())
                }
                _ => ("vault saves", decode::<VaultRevision>(bytes)?.sync_change()),
            };
            check_vault_record(target, bytes, &change, realm).map_err(RowError::unreadable)?;
            (kind, change, Ok(()))
        }
        // Rights travel as state events of their own, and the others are in no shard manifest.
        DocumentTarget::Group { .. }
        | DocumentTarget::GroupAuthorization { .. }
        | DocumentTarget::RealmAuthorization { .. }
        | DocumentTarget::RealmConfig { .. }
        | DocumentTarget::User { .. }
        | DocumentTarget::MetadataRegistry { .. }
        | DocumentTarget::MetadataCreateEvent { .. }
        | DocumentTarget::MetadataDocumentLifecycle { .. }
        | DocumentTarget::MetadataGraphLifecycle { .. }
        | DocumentTarget::NodeUsage { .. }
        | DocumentTarget::WatchInterest { .. }
        | DocumentTarget::WatchSubscription { .. }
        | DocumentTarget::NodeInfo { .. }
        | DocumentTarget::EmailPreference { .. }
        | DocumentTarget::WebhookSubscription { .. }
        | DocumentTarget::OwnerSecret { .. } => {
            return Err(RowError::unreadable("no shard manifest names this kind"));
        }
    };
    checked.map_err(RowError::unreadable)?;
    Ok((kind, change))
}

fn fitting(fits: bool) -> Result<(), String> {
    match fits {
        true => Ok(()),
        false => Err("its document does not match its name, realm or bounds".to_string()),
    }
}

/// The shard in the first bytes of a key of the shard manifest.
pub(super) fn listed_placement(key: &[u8]) -> Option<PlacementRef> {
    let strategy_id = Ulid::from_bytes(*key.first_chunk()?);
    let shard = u32::from_be_bytes(*key.get(24..)?.first_chunk()?);
    Some(PlacementRef { strategy_id, shard })
}

/// Whether `target` is a save of a vault that a later one replaced.
fn is_retired(old: &OldNode, target: &DocumentTarget) -> Result<bool, BackupError> {
    if !matches!(target, DocumentTarget::VaultRevision { .. }) {
        return Ok(false);
    }
    let key = target.storage_key();
    let is_gone = old.get(target.storage_keyspace(), &key)?.is_none();
    Ok(is_gone && old.get(VAULT_RETIRED_KEYSPACE, &key)?.is_some())
}

/// Whether `target` is a write of a secret or of a notification setting.
fn is_register(target: &DocumentTarget) -> bool {
    REGISTER_SPACES.contains(&target.storage_keyspace())
}

/// Whether the announcements tell what the old outbox row of `change` wanted to tell.
fn is_stored(
    old: &OldNode,
    target: &DocumentTarget,
    change: &DocumentChange,
) -> Result<bool, RowError> {
    let (space, key) = match target {
        // The registry follows from the events, and the node tells its own facts as they are now.
        DocumentTarget::MetadataRegistry { .. }
        | DocumentTarget::NodeUsage { .. }
        | DocumentTarget::NodeInfo { .. }
        | DocumentTarget::WatchInterest { .. } => return Ok(true),
        // The deletion of its document tells it too.
        DocumentTarget::MetadataGraphLifecycle { .. } => {
            (GRAPH_LIFECYCLE_KEYSPACE, target.storage_key())
        }
        DocumentTarget::WatchSubscription { .. }
        | DocumentTarget::EmailPreference { .. }
        | DocumentTarget::WebhookSubscription { .. }
        | DocumentTarget::OwnerSecret { .. } => (SYNC_REVISION_KEYSPACE, sync_revision_key(target)),
        DocumentTarget::MetadataDocumentLifecycle { document_id }
        | DocumentTarget::MetadataCreateEvent { document_id, .. }
            if change.kind == DocumentChangeKind::Upsert =>
        {
            let logged = document_event_key(*document_id, change.current.event_id);
            (EVENT_LOG_KEYSPACE, logged)
        }
        _ => {
            let listed = shard_manifest_key(&change.placement, target);
            let Some(listed) = old.get(SHARD_MANIFEST_KEYSPACE, &listed)? else {
                return Ok(false);
            };
            return Ok(decode::<ShardManifestEntry>(&listed)?.revision >= change.current);
        }
    };
    Ok(old.get(space, &key)?.is_some())
}

#[cfg(test)]
#[path = "announce_tests.rs"]
pub(in crate::migrate) mod tests;
