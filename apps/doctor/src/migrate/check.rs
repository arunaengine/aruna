//! Reads a stopped node completely and writes what it holds into one file, which `compare` puts
//! beside those of the other nodes, or beside that of the same node before its migration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::check_form;
use super::compare::{
    AUTHOR, Entry, FLOOR, Finding, Form, GRAPH_STATE, KindSum, Line, NEWEST, NodeLine, Place,
    REPLACED, RUNS, SETTLE_PLACEMENT, ShardSum, Weight, short,
};
use super::decide::{KEPT_RUNS, hides_compute};
use super::earlier_rows::{NARROW_LINKS, read_facts, read_link};
use super::kinds::{Kind, kind_in};
use super::later_rows::{Told, tell_row};
use super::registers::{REGISTER_SPACES, RegisterWrite, counting_writes, writer_view};
use super::release::{Release, TAKEN};
use super::rows::{OldNode, RowError, decode};
use super::sync_store::is_left;
use crate::bundle::{check_target_path, node_id};
use crate::error::CliError;
use crate::migrate::refused;
use crate::repair::cursor_repair::{GraphMeta, GraphRow, graph_clock, graph_meta};
use crate::repair::node_layout::{open_stopped, refuse_newer, stored_layout};
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::auth::LASTING_GRANT_SECS;
use aruna_core::credential_encryption::{CredentialEncryptionKey, open_bytes};
use aruna_core::document::{
    DocumentChange, DocumentSyncRevision, DocumentTarget, ShardManifestEntry,
};
use aruna_core::git::{GitPackRecord, GitRecord};
use aruna_core::id::NodeId;
use aruna_core::keyspaces as names;
use aruna_core::metadata::{MetadataDeleteRecord, MetadataLifecycleRecord, MetadataRawRevision};
use aruna_core::placement::cover::{ShardSet, document_shard};
use aruna_core::placement::resolver::PlacementResolutionContext;
use aruna_core::placement::{resolve_shard_holders, target_placement_ref};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::repository::link::RepositoryLink;
use aruna_core::storage_entries::{
    create_event_key, document_event_key, metadata_document_key, metadata_registry_key,
    reducer_state_key, registry_index_entries, shard_manifest_key,
};
use aruna_core::structs::execution::notification_watch::parse_watch_key;
use aruna_core::structs::identity::auth::Role;
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::node_layout::{MIGRATION_ROW, SOURCE_ROW};
use aruna_core::structs::identity::node_state::PersistedNodeState;
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmConfigDocument};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::persistent_id::PersistentIdMapping;
use aruna_core::structs::placement::policy::document::PlacementPolicyDocument;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::placement::transition::PlacementTransition;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion, BlobVersionState,
    BucketInfo, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::format::StoredLayout;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::storage::share::{ShareLink, ShareTarget};
use aruna_core::structs::storage::usage::DIRTY_PREFIX;
use aruna_core::types::RoleId;
use aruna_core::user::id::UserId;
use aruna_storage::storage::sealing::row_aad;
use blake3::Hasher;
use byteview::ByteView;
use commonstorage::backup::BackupError;
use commonstorage::{Database, OpenOptions, Readable, Snapshot};
use craqle::{Dot, GraphReplicaSnapshot, VectorClock};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::io::{BufWriter, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use ulid::Ulid;

/// The rows between two lines about the progress.
const PROGRESS_ROWS: u64 = 1_000_000;
/// The kind of the keyspaces that the migration drops, joins or fills.
pub(super) const CHANGED_KEYSPACE: &str = "keyspace of another form";
/// The keyspaces whose rows get another form one by one, so that their number stays.
const SAME_NUMBER: [&str; 9] = [
    names::NOTIFICATION_INBOX_KEYSPACE,
    names::NOTIFICATION_OUTBOX_KEYSPACE,
    names::OBJECT_METADATA_KEYSPACE,
    names::ABE_REKEY_KEYSPACE,
    names::STORAGE_BACKEND_KEYSPACE,
    names::BACKEND_INDEX_KEYSPACE,
    names::SCHEDULE_INDEX_KEYSPACE,
    names::AUTOMATIONS_KEYSPACE,
    names::AUTOMATION_RUNS_KEYSPACE,
];

/// The keyspaces that keep their rows and get others from the event log: the checkpoints of edits
/// from before release 3.0.0-alpha.134, and the jobs that make the text of a document anew.
const MORE_ROWS: [&str; 3] = [
    names::METADATA_CHECKPOINT_KEYSPACE,
    names::DOCUMENT_JOB_KEYSPACE,
    names::MATERIALIZATION_JOB_KEYSPACE,
];

/// The bytes of the key of a source root.
const ROOT_KEY_BYTES: usize = 48;

/// One `check` invocation.
#[derive(Clone, Debug, Default)]
pub struct CheckRequest {
    /// Folder of the stopped node, before or after its migration.
    pub database_path: PathBuf,
    /// Metadata folder of a node before its migration; defaults to `<database_path>/craqle`.
    pub craqle_path: Option<PathBuf>,
    /// Its document sync database; defaults to `<database_path>/document-sync`.
    pub sync_path: Option<PathBuf>,
    /// The new file for the result; without it the result is printed.
    pub output: Option<PathBuf>,
    /// Where the files of the default storage lie, if not at the path their rows name.
    pub files_at: Option<PathBuf>,
    /// Reads each stored file to compare its hash.
    pub hash_files: bool,
    /// The release that wrote a node before its migration, unless its data shows it.
    pub release: Option<Release>,
}

pub async fn check_node(request: CheckRequest) -> Result<(), CliError> {
    let write = move || write_result(request);
    Ok(tokio::task::spawn_blocking(write).await??)
}

fn write_result(request: CheckRequest) -> Result<(), BackupError> {
    let Some(output) = request.output.clone() else {
        let check = Check::read(request)?;
        if check.is_first() {
            eprintln!("{FIRST_STEP}");
        }
        return check.write(std::io::stdout().lock());
    };
    // Told before the node is read, which may take long.
    if output.try_exists()? {
        let output = output.display();
        return Err(refused(format!("{output} exists already; name a new file")));
    }
    let others = [&request.craqle_path, &request.sync_path, &request.files_at];
    let others = others.into_iter().flatten().map(PathBuf::as_path);
    let folders: Vec<_> = others.chain([request.database_path.as_path()]).collect();
    check_target_path(&folders, &output)?;
    let check = Check::read(request)?;
    let findings = check.findings();
    let is_first = check.is_first();
    let file = File::create_new(&output)?;
    check.write(BufWriter::new(&file))?;
    file.sync_all()?;
    if !findings.is_empty() {
        println!("Found on this node alone:");
    }
    for finding in &findings {
        println!("- {finding}");
    }
    if findings.iter().any(|finding| finding.what == OPEN_CHANGES) {
        println!("{SETTLE_PLACEMENT}");
    }
    if is_first {
        println!("{FIRST_STEP}");
    }
    println!(
        "{} holds the result. Put it beside the others with `compare`.",
        output.display()
    );
    Ok(())
}

/// One pass over a node. It keeps an entry for each group, user, document and bucket, and eight
/// bytes for each stored copy and version.
pub(super) struct Check {
    node: Arc<StoppedNode>,
    /// Opens the rows that the node seals at rest.
    row_key: CredentialEncryptionKey,
    request: CheckRequest,
    config: RealmConfigDocument,
    /// The shards of each node by the settings this node has, and its own ones.
    holders: BTreeMap<String, ShardSet>,
    held: ShardSet,
    entries: BTreeMap<(&'static str, String), Held>,
    /// What is wrong and where.
    findings: BTreeMap<(&'static str, String), Finding>,
    /// The documents by the id the graph store gives their graph.
    graphs: HashMap<[u8; 16], String>,
    /// The short names of the stored copies in order, and of those whose file is not as it should be.
    copies: Vec<u64>,
    lost_copies: Vec<u64>,
    versions: Vec<u64>,
    /// The writes of secrets and notification settings, with their keys.
    registers: Vec<RegisterWrite>,
    /// Whether the folder of a storage is there.
    folders: BTreeMap<PathBuf, bool>,
    problems: Vec<String>,
}

impl Check {
    pub(super) fn read(request: CheckRequest) -> Result<Self, BackupError> {
        let mut check = Self::open(request)?;
        let mut names = check.node.names()?;
        // A version is read after the copies it names, and a graph after its document.
        names.sort_by_key(|name| match name.as_str() {
            names::BLOB_LOCATIONS_KEYSPACE | names::PENDING_LOCATION_KEYSPACE => 0,
            names::BLOB_HEAD_KEYSPACE => 2,
            name if name.starts_with(names::GRAPH_SPACE_PREFIX) => 3,
            _ => 1,
        });
        for name in names {
            check.read_keyspace(&name)?;
        }
        check.add_registers()?;
        if !check.problems.is_empty() {
            let problems = check.problems.join("\n- ");
            return Err(refused(format!(
                "this node cannot be checked. {TAKEN} What stands in the way:\n- {problems}"
            )));
        }
        let own = *check.node.id();
        if (check.node.get(names::NODE_INFO_KEYSPACE, &own)?).is_none() {
            check.find(Weight::Left, NO_FACTS, "this node", &hex::encode(own));
        }
        check.find_gaps();
        Ok(check)
    }

    /// Whether the first step of the migration has yet to change the folder of a later release.
    fn is_first(&self) -> bool {
        self.node.is_untouched() && self.node.release() == Release::Alpha232
    }

    /// Writes the result line by line, as [`Line`] describes it.
    pub(super) fn write(self, mut output: impl Write) -> Result<(), BackupError> {
        let findings = self.findings();
        let node = NodeId::from_bytes(self.node.id()).map_err(std::io::Error::other)?;
        let others = self.config.nodes.iter();
        let others = others.filter(|other| other.kind.is_sync_eligible());
        let mut write = |line: &Line| -> Result<(), BackupError> {
            serde_json::to_writer(&mut output, line).map_err(std::io::Error::from)?;
            Ok(output.write_all(b"\n")?)
        };
        write(&Line::Node(NodeLine {
            realm: self.config.realm_id.to_string(),
            node: node.to_string(),
            form: self.node.form(),
            untouched: self.node.is_untouched(),
            waits: (self.node.get(names::NODE_STATE_KEYSPACE, MIGRATION_ROW)?).is_some(),
            realm_nodes: others.map(|other| other.node_id.clone()).collect(),
            holders: self.holders,
        }))?;
        let (mut kinds, mut shards) = (BTreeMap::new(), BTreeMap::new());
        for ((kind, id), mut held) in self.entries {
            // Only rows that are left over name such a document, which the findings tell.
            if kind == "document" && held.facts.is_empty() {
                continue;
            }
            // Whoever became a holder of a deleted document later got only its deletion.
            if held.has("delete") && !held.has("record") {
                let facts = held.facts.iter_mut();
                let facts = facts.filter(|(name, ..)| !["delete", NEWEST].contains(&&**name));
                facts.for_each(|(_, is_own, _)| *is_own = true);
            }
            let entry = held.into_entry(kind, id);
            KindSum::add(&mut kinds, &entry);
            ShardSum::add(&mut shards, &entry);
            write(&Line::Entry(entry))?;
        }
        for finding in findings {
            write(&Line::Finding(finding))?;
        }
        let kinds = kinds.into_values().map(Line::Kind);
        let shards = shards.into_values().map(Line::Shard);
        for line in kinds.chain(shards).chain([Line::End]) {
            write(&line)?;
        }
        Ok(output.flush()?)
    }

    fn findings(&self) -> Vec<Finding> {
        self.findings.values().cloned().collect()
    }

    fn open(request: CheckRequest) -> Result<Self, BackupError> {
        let node = StoppedNode::open(&request)?;
        let state = node.get(names::NODE_STATE_KEYSPACE, names::NODE_STATE_KEY)?;
        let state = state.ok_or_else(|| refused("the node has no identity".to_string()))?;
        let state: PersistedNodeState = decode(&state).map_err(std::io::Error::other)?;
        let config = node.get(names::REALM_CONFIG_KEYSPACE, &state.realm_id.0)?;
        let Some(config) = config else {
            return Err(refused(
                "the node holds no settings of its realm".to_string(),
            ));
        };
        let config: RealmConfigDocument =
            decode_short(&config, 6, node.is_untouched()).map_err(|error| {
                refused(format!(
                    "the settings of the realm have an unknown form: {error}"
                ))
            })?;
        let shards = config.strategies.iter().flat_map(|strategy| {
            (0..strategy.shard_count).map(|shard| PlacementRef {
                strategy_id: strategy.strategy_id,
                shard,
            })
        });
        let mut holders = BTreeMap::<String, ShardSet>::new();
        for shard in shards {
            for holder in resolve_shard_holders(&config, &shard) {
                holders.entry(holder.to_string()).or_default().insert(shard);
            }
        }
        let id = NodeId::from_bytes(node.id()).map_err(std::io::Error::other)?;
        Ok(Self {
            held: holders.get(&id.to_string()).cloned().unwrap_or_default(),
            holders,
            node: Arc::new(node),
            row_key: CredentialEncryptionKey::derive(&state.net_secret_key),
            request,
            config,
            entries: BTreeMap::new(),
            findings: BTreeMap::new(),
            graphs: HashMap::new(),
            copies: Vec::new(),
            lost_copies: Vec::new(),
            versions: Vec::new(),
            registers: Vec::new(),
            folders: BTreeMap::new(),
            problems: Vec::new(),
        })
    }

    fn read_keyspace(&mut self, name: &str) -> Result<(), BackupError> {
        // The graph store of this release makes keyspaces of its own, which no old node has.
        let is_own = self.node.form() == Form::New && name.starts_with(names::GRAPH_SPACE_PREFIX);
        let known = kind_in(self.node.release(), name);
        let Some(kind) = known.or(is_own.then_some(Kind::Absent)) else {
            if self.node.is_untouched() {
                self.find(Weight::Unchecked, OTHER_ROWS, name, "any of them");
                return Ok(());
            }
            let problem = format!("this command does not know the keyspace {name}");
            self.problems.push(problem);
            return Ok(());
        };
        let (mut rows, mut unreadable, mut first) = (0, 0, None);
        let node = self.node.clone();
        for row in node.rows(name)? {
            let (key, value) = row?;
            rows += 1;
            if u64::is_multiple_of(rows, PROGRESS_ROWS) {
                eprintln!("{name}: {rows} rows read");
            }
            match self.read_row(name, kind, &key, &value) {
                Ok(()) => {}
                Err(RowError::Stopped(error)) => return Err(error),
                Err(RowError::Unreadable(error)) => {
                    unreadable += 1;
                    first.get_or_insert_with(|| format!("{}: {error}", hex::encode(&key)));
                }
            }
            match node.tell_row(name, &key, &value) {
                Ok(told) => told.iter().for_each(|told| self.find_told(told)),
                Err(RowError::Stopped(error)) => return Err(error),
                // What stops the migration or gets lost has to be told completely.
                Err(RowError::Unreadable(error)) => self.problems.push(format!(
                    "the row {} of the keyspace {name} cannot be read: {error}",
                    hex::encode(&key)
                )),
            }
        }
        // A secret or a setting that cannot be read would leave an older one in the result.
        let is_loose = self.node.is_untouched() && !REGISTER_SPACES.contains(&name);
        if let Some(first) = first.as_ref().filter(|_| is_loose) {
            let found = self.find(Weight::Unchecked, OTHER_ROWS, name, first);
            found.number = unreadable;
        } else if let Some(first) = first {
            self.problems.push(format!(
                "{unreadable} rows of the keyspace {name} have an unknown form, the first one is \
                 {first}"
            ));
        }
        match name {
            names::BLOB_LOCATIONS_KEYSPACE | names::PENDING_LOCATION_KEYSPACE => {
                self.copies.sort_unstable();
                self.lost_copies.sort_unstable();
            }
            names::BLOB_VERSIONS_KEYSPACE => self.versions.sort_unstable(),
            _ => {}
        }
        Ok(())
    }

    fn read_row(
        &mut self,
        name: &str,
        kind: Kind,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), RowError> {
        match name {
            names::REALM_CONFIG_KEYSPACE if key != self.config.realm_id.0 => {
                return Err(RowError::unreadable("it is not of the realm of this node"));
            }
            names::REALM_CONFIG_KEYSPACE => return self.add_settings(),
            names::AUTH_KEYSPACE => match <[u8; 16]>::try_from(key) {
                Ok(group) => {
                    let rights: GroupAuthorizationDocument = decode(value)?;
                    let group_id = Ulid::from_bytes(group);
                    self.find_administrators(
                        AdminDocumentTarget::Group { group_id },
                        &rights.roles,
                    )?;
                    let held = self.group(group);
                    held.count("rights", key, &encoded(&rights)?);
                }
                Err(_) => {
                    let rights: RealmAuthorizationDocument = decode(value)?;
                    let realm_id = rights.realm_id;
                    self.find_administrators(
                        AdminDocumentTarget::Realm { realm_id },
                        &rights.roles,
                    )?;
                    let held = self.entry("realm rights", "all", Place::Everywhere);
                    held.count("content", key, &encoded(&rights)?);
                }
            },
            names::GROUP_KEYSPACE => {
                let group = encoded(&decode::<Group>(value)?)?;
                self.group(id_bytes(key)?).count("record", key, &group);
            }
            names::OWNER_INDEX_KEYSPACE => {
                let group = *key.last_chunk().ok_or_else(too_short)?;
                self.group(group).count("owner", key, value);
            }
            // The value names the user, whom a login finds by it.
            names::SUBJECT_INDEX_KEYSPACE => {
                let user_id = UserId::from_storage_key(value)?;
                self.user(user_id).count("logins", key, value);
            }
            names::USER_KEYSPACE => {
                let mut user: User = decode(value)?;
                // Their order means nothing, and the decision of the realm sorts them.
                user.subject_ids.sort();
                let user_id = UserId::from_storage_key(key)?;
                self.user(user_id).count("record", key, &encoded(&user)?);
            }
            names::VAULT_REVISION_KEYSPACE
            | names::USER_KEY_KEYSPACE
            | names::VAULT_RETIRED_KEYSPACE => {
                let (user_id, revision_id) = parse_watch_key(key)?;
                let place = self.place(&DocumentTarget::VaultRevision {
                    realm_id: self.config.realm_id,
                    user_id,
                    revision_id,
                });
                let held = self.entry("vault", &user_id.to_string(), place);
                let save = format!("save {revision_id}");
                match name {
                    names::USER_KEY_KEYSPACE => held.count("public keys", key, value),
                    // Another holder may never have had the replaced save.
                    names::VAULT_RETIRED_KEYSPACE => {
                        let mark = format!("{REPLACED}{save}").into();
                        held.facts.push((mark, true, Fact::Number(1)));
                    }
                    _ => held.add_row(save.into(), false, key, value),
                }
            }
            names::DISTRIBUTION_KEYSPACE => {
                let id = Ulid::from_bytes(id_bytes(key)?).to_string();
                let held = self.entry("distributed bucket", &id, Place::Everywhere);
                held.count("content", key, value);
            }
            names::WATCH_SUBSCRIPTIONS_KEYSPACE => {
                let (_, watch) = parse_watch_key(key)?;
                let held = self.entry("watch", &watch.to_string(), Place::Everywhere);
                held.count("content", key, value);
            }
            names::PLACEMENT_POLICY_KEYSPACE => {
                let policy = encoded(&PlacementPolicyDocument::from_bytes(value)?)?;
                let policy_id = Ulid::from_bytes(id_bytes(key)?);
                let place = self.place(&DocumentTarget::PlacementPolicy { policy_id });
                let held = self.entry("placement policy", &policy_id.to_string(), place);
                held.count("content", key, &policy);
            }
            names::SHARD_MANIFEST_KEYSPACE => return self.add_revision(key, decode(value)?),
            names::SYNC_REVISION_KEYSPACE => {
                self.add_watcher(key, value)?;
                self.add_other(name, kind, key, value);
            }
            names::METADATA_INDEX_KEYSPACE
            | names::EVENT_LOG_KEYSPACE
            | names::DOCUMENT_LIFECYCLE_KEYSPACE
            | names::RAW_REVISION_KEYSPACE
            | names::ID_MAPPING_KEYSPACE
            | names::REPOSITORY_LINK_KEYSPACE
            | names::GIT_RECORD_KEYSPACE
            | names::GIT_PACK_KEYSPACE => return self.read_document(name, key, value),
            names::DOCUMENT_INDEX_KEYSPACE
            | names::GROUP_UPDATED_KEYSPACE
            | names::RECENT_INDEX_KEYSPACE
            | names::PATH_CLAIM_KEYSPACE => {
                let held = self.document(*key.last_chunk().ok_or_else(too_short)?);
                held.listed = held.listed.saturating_add(1);
            }
            names::DOCUMENT_JOB_KEYSPACE | names::PENDING_PROJECTION_KEYSPACE => {
                self.document(*key.first_chunk().ok_or_else(too_short)?)
                    .is_open = true;
                self.add_other(name, kind, key, value);
            }
            names::DOCUMENT_IRI_KEYSPACE => {
                let links = match self.node.form() {
                    Form::Old => 1,
                    Form::New => value.len() as u64 / 64,
                };
                self.document(*key.first_chunk().ok_or_else(too_short)?)
                    .links += links;
            }
            names::NODE_STATE_KEYSPACE if key == MIGRATION_ROW => {
                let step = String::from_utf8_lossy(value);
                self.find(Weight::Left, NOT_READY, "this node", &step);
            }
            // Only the migrated node has it.
            names::NODE_STATE_KEYSPACE if key == SOURCE_ROW => {}
            // Before the first step they have an even older form. Those of others stay behind.
            names::NODE_INFO_KEYSPACE if !self.node.is_untouched() && key == self.node.id() => {
                let facts = match self.node.form() {
                    Form::Old => read_facts(value)?,
                    Form::New => decode(value)?,
                };
                let held = self.entry("keyspace", "node_info", Place::Node);
                held.count_own("rows", key, &encoded(&facts)?);
            }
            names::SHARE_LINK_KEYSPACE => {
                let link = open_bytes(&self.row_key, value, &row_aad(name, key));
                let link = link.map_err(RowError::unreadable)?;
                let link: ShareLink = match self.node.form() {
                    Form::Old => read_link(&link)?,
                    Form::New => decode(&link)?,
                };
                let is_narrow = match &link.target {
                    ShareTarget::Dataset {
                        places, contents, ..
                    } => places.as_ref().is_some_and(Vec::is_empty) && contents.is_empty(),
                    _ => false,
                };
                let is_told =
                    self.node.form() == Form::New || self.node.release() != Release::Alpha159;
                if is_told && is_narrow && link.revoked_at.is_none() {
                    let id = link.id.to_string();
                    self.find(Weight::Left, NARROW_LINKS, "this node", &id);
                }
                let held = self.entry("keyspace", "share_links", Place::Node);
                held.count_own("rows", key, &encoded(&link)?);
            }
            names::S3_BUCKET_KEYSPACE => {
                let bucket: BucketInfo = decode(value)?;
                let name = String::from_utf8_lossy(key);
                let held = self.entry("bucket", &name, Place::Node);
                held.count_own("record", key, &encoded(&bucket)?);
            }
            names::BLOB_LOCATIONS_KEYSPACE | names::PENDING_LOCATION_KEYSPACE => {
                return self.add_copy(key, &decode(value)?);
            }
            names::BLOB_VERSIONS_KEYSPACE => return self.add_version(key, &decode(value)?),
            names::BLOB_HEAD_KEYSPACE => {
                let head = decode_short(value, 1, self.node.is_untouched())?;
                return self.add_head(key, &head);
            }
            _ if REGISTER_SPACES.contains(&name) => {
                let (node, realm_id) = (self.node.clone(), self.config.realm_id);
                let write = RegisterWrite::read(realm_id, (name, value), |key| {
                    let row = node.get(names::SYNC_REVISION_KEYSPACE, key)?;
                    Ok(row.map(|row| row.to_vec()))
                });
                self.registers.push(write?);
                self.add_other(name, kind, key, value);
            }
            names::CRAQLE_GRAPHS_KEYSPACE => return self.add_graph(key, value),
            names::CRAQLE_QUADS_KEYSPACE => {
                let (graph, quad) = key.split_first_chunk().ok_or_else(too_short)?;
                self.add_quad(graph, quad, read_dots(value)?)?;
            }
            names::CRAQLE_ROWS_KEYSPACE => {
                let graph = GraphRow::decode(value).map_err(RowError::unreadable)?;
                let id = id_bytes(key)?;
                if let Some(meta) = &graph.meta {
                    self.add_rights(&id, meta)?;
                    self.add_clock(&id, &meta.clock)?;
                }
                for (quad, dots) in graph.quads {
                    self.add_quad(&id, quad.map(u128::to_be_bytes).as_flattened(), dots)?;
                }
            }
            _ => self.add_other(name, kind, key, value),
        }
        Ok(())
    }

    /// Adds each part of the settings and each revoked token.
    fn add_settings(&mut self) -> Result<(), RowError> {
        let mut settings = lasting(&self.config);
        let held = self.entry("realm settings", "all", Place::Everywhere);
        held.number(FLOOR, settings.revocation_floor);
        // `decide` adds this one policy to the settings of the earlier release, so it is a fact of
        // its own.
        let is_earlier = self.node.release() == Release::Alpha159;
        let held = self.entry("realm settings", "all", Place::Everywhere);
        if is_earlier
            && hides_compute(&settings)
            && settings.features.get(&Feature::Runs) == Some(&KEPT_RUNS)
        {
            settings.features.remove(&Feature::Runs);
            held.count(RUNS, b"", b"");
        }
        let settings = serde_json::to_value(settings).map_err(RowError::unreadable)?;
        for (part, value) in settings.as_object().into_iter().flatten() {
            // Every node moves the floor on its own, and the tokens follow.
            if part.starts_with("revo") {
                continue;
            }
            let part: Cow<'static, str> = Cow::Owned(part.replace('_', " "));
            // The order of a list means nothing here.
            let values = value
                .as_array()
                .map_or(std::slice::from_ref(value), Vec::as_slice);
            for value in values {
                held.add_row(part.clone(), false, b"", value.to_string().as_bytes());
            }
        }
        let changes = self.config.placement_transitions.iter();
        let changes = changes.filter(|change| !change.is_terminal());
        let changes = changes.map(|change| (change.plan.transition_id, self.tell_change(change)));
        for (id, (shards, told)) in changes.collect::<Vec<_>>() {
            let found = self.find(Weight::Lost, OPEN_CHANGES, &id.to_string(), &told);
            found.number = shards;
        }
        for token in self.config.revoked_tokens.clone() {
            // The migration lets each entry of the earlier release end a week later, as this one
            // reads it.
            let ends = match (self.node.form(), self.node.release()) {
                (Form::Old, Release::Alpha159) => {
                    token.expires_at.saturating_add(LASTING_GRANT_SECS)
                }
                _ => token.expires_at,
            };
            let id = token.token_hash.get(..16).unwrap_or(&token.token_hash);
            let held = self.entry("revoked token", id, Place::Everywhere);
            held.text("refused until", ends.to_string());
            held.count("token", token.token_hash.as_bytes(), b"");
        }
        Ok(())
    }

    /// The number of shards that `change` still has to move, and which ones between which nodes.
    fn tell_change(&self, change: &PlacementTransition) -> (u64, String) {
        let open = change.plan.buckets.iter();
        let open: Vec<_> = (open.filter(|plan| change.completion(plan.bucket).is_none())).collect();
        let old: BTreeSet<_> = open.iter().flat_map(|plan| &plan.old_holders).collect();
        let new: BTreeSet<_> = open.iter().flat_map(|plan| &plan.target_holders).collect();
        let nodes = |nodes: Vec<&NodeId>| {
            let nodes = nodes.into_iter().map(|node| {
                let id = node.to_string();
                let is_known = self.config.nodes.iter().any(|known| known.node_id == id);
                let gone = if is_known {
                    ""
                } else {
                    " (no node of the realm)"
                };
                format!("{}{gone}", short(&id))
            });
            nodes.collect::<Vec<_>>().join(" and ")
        };
        let told = format!(
            "shards {} of strategy {}, held by {}, go to {}",
            tell_ranges(open.iter().map(|plan| plan.bucket).collect()),
            change.plan.strategy_id,
            nodes(old.iter().copied().collect()),
            nodes(new.difference(&old).copied().collect())
        );
        (open.len() as u64, told)
    }

    /// Names each administrator role whose definition the node never recorded. This release takes it
    /// for no administrator role, so nobody could change the administrators any more.
    fn find_administrators(
        &mut self,
        target: AdminDocumentTarget,
        roles: &HashMap<RoleId, Role>,
    ) -> Result<(), RowError> {
        let (of, name) = match &target {
            AdminDocumentTarget::Group { group_id } => (format!("group {group_id}"), "admin"),
            _ => ("the realm".to_string(), "realm_admin"),
        };
        let state = reducer_state_key(&target);
        let state = self.node.get(names::DOCUMENT_STATE_KEYSPACE, &state)?;
        let state = state.map(|state| decode::<AdminDocumentState>(&state));
        let state = state.transpose()?;
        // `decide` records the definitions, so only a migrated node may not lack one.
        let weight = match self.node.form() {
            Form::Old => Weight::Left,
            Form::New => Weight::Lost,
        };
        let roles: BTreeMap<_, _> = roles.iter().filter(|(_, role)| role.name == name).collect();
        for role_id in roles.into_keys() {
            if (state.as_ref()).is_some_and(|state| state.administrator_role(*role_id, None)) {
                continue;
            }
            let roles = &mut self.find(weight, NO_DEFINITION, "this node", "").first;
            // There are few of them, so each one is named.
            let comma = if roles.is_empty() { "" } else { ", " };
            roles.push_str(&format!("{comma}role {role_id} ({name}) of {of}"));
        }
        Ok(())
    }

    /// Reads a row that belongs to one metadata document.
    fn read_document(&mut self, name: &str, key: &[u8], value: &[u8]) -> Result<(), RowError> {
        let document = match name {
            names::METADATA_INDEX_KEYSPACE => key.last_chunk(),
            _ => key.first_chunk(),
        };
        let document = *document.ok_or_else(too_short)?;
        let (fact, row) = match name {
            names::METADATA_INDEX_KEYSPACE => {
                let mut record: MetadataRegistryRecord = decode(value)?;
                if key != metadata_registry_key(record.group_id, record.document_id).as_ref() {
                    return Err(RowError::unreadable("its key names another document"));
                }
                self.check_lists(&record, value)?;
                // Every node derives the holders from the settings.
                record.holder_node_ids.clear();
                ("record", encoded(&record)?)
            }
            names::EVENT_LOG_KEYSPACE => {
                let (revision, content, state) = read_event(self.node.form(), key, value)?;
                let held = self.document(document);
                held.count("events", &revision.1.to_bytes(), &content);
                if let Some(state) = state {
                    let name = format!("{GRAPH_STATE}{}", revision.1);
                    held.add_row(name.into(), false, b"", &state);
                }
                held.newest = held.newest.max(Some(revision));
                return Ok(());
            }
            // In the old node every other row repeats an event.
            names::DOCUMENT_LIFECYCLE_KEYSPACE if value.first() != Some(&1) => {
                if self.node.form() == Form::Old {
                    return Ok(());
                }
                // A node that ran since its migration also has deletions of the present form.
                let MetadataLifecycleRecord::DeleteSeen { delete } = decode(value)? else {
                    return Err(RowError::unreadable("only a delete may be here"));
                };
                ("delete", encoded(&delete)?)
            }
            names::DOCUMENT_LIFECYCLE_KEYSPACE => {
                let delete: MetadataDeleteRecord = decode(value.get(1..).unwrap_or_default())?;
                ("delete", encoded(&delete)?)
            }
            names::RAW_REVISION_KEYSPACE => {
                let (_, last, shown, _) = decode::<ShownState>(value)?;
                // It also holds the last edit of the owner while a profile refuses that one.
                self.document(document).count_own("kept text", key, value);
                // A row from before holds the joined text, which is the one shown, beside an older.
                let shown = shown.map(|shown| match shown.merged {
                    Some(joined) => (last, joined.jsonld),
                    None => (shown.winning_event_id, shown.jsonld),
                });
                ("shown text", encoded(&shown)?)
            }
            names::ID_MAPPING_KEYSPACE => {
                let mapping: PersistentIdMapping =
                    decode_short(value, 1, self.node.is_untouched())?;
                let place = self.document_place(document);
                let id = Ulid::from_bytes(document).to_string();
                let held = self.entry("persistent id", &id, place);
                held.text("state", format!("{:?}", mapping.status).to_lowercase());
                held.count("content", key, &encoded(&mapping)?);
                return Ok(());
            }
            names::REPOSITORY_LINK_KEYSPACE => {
                let link: RepositoryLink = decode(value)?;
                let place = self.document_place(document);
                let id = format!("{}/{}", link.document_id, link.link_id);
                let held = self.entry("repository link", &id, place);
                held.count("content", key, &encoded(&link)?);
                return Ok(());
            }
            names::GIT_RECORD_KEYSPACE => ("Git records", encoded(&decode::<GitRecord>(value)?)?),
            // Each node that packed the same data has a row of its own for it.
            _ => ("Git packs", decode::<GitPackRecord>(value)?.bytes.to_vec()),
        };
        self.document(document).count(fact, key, &row);
        Ok(())
    }

    /// Finds the lists of documents that do not name `record`, whose stored form is `value`.
    fn check_lists(
        &mut self,
        record: &MetadataRegistryRecord,
        value: &[u8],
    ) -> Result<(), RowError> {
        let by_document = metadata_document_key(record.document_id);
        let mut rows = vec![(names::DOCUMENT_INDEX_KEYSPACE, by_document, value.into())];
        if self.node.form() == Form::New {
            rows.extend(registry_index_entries(record));
        }
        for (space, key, value) in rows {
            if self.node.get(space, &key)?.as_deref() != Some(&*value) {
                let what = "documents that a list of documents lacks";
                self.find(Weight::Lost, what, space, &record.document_id.to_string());
            }
        }
        Ok(())
    }

    /// Adds the newest revision of a document, which the holders of its shard compare.
    fn add_revision(&mut self, key: &[u8], row: ShardManifestEntry) -> Result<(), RowError> {
        let (strategy, rest) = key.split_first_chunk().ok_or_else(too_short)?;
        let shard = rest.get(8..).and_then(|shard| shard.first_chunk());
        let placement = PlacementRef {
            strategy_id: Ulid::from_bytes(*strategy),
            shard: u32::from_be_bytes(*shard.ok_or_else(too_short)?),
        };
        let ShardManifestEntry { target, revision } = row;
        if key != shard_manifest_key(&placement, &target).as_ref() {
            return Err(RowError::unreadable("its key names another document"));
        }
        if let DocumentTarget::VaultRevision { .. } = &target {
            // The entry of a save that a later one replaced goes with the migration.
            let save = target.storage_key();
            let is_gone = self
                .node
                .get(names::VAULT_REVISION_KEYSPACE, &save)?
                .is_none();
            if is_gone && (self.node.get(names::VAULT_RETIRED_KEYSPACE, &save)?).is_some() {
                return Ok(());
            }
        }
        let place = Place::Shard(placement);
        let (kind, id) = match &target {
            DocumentTarget::MetadataDocumentLifecycle { document_id } => {
                let held = self.document(document_id.to_bytes());
                held.place = place;
                held.text(NEWEST, revision.event_id.to_string());
                return Ok(());
            }
            DocumentTarget::PersistentIdMapping { document_id } => {
                ("persistent id", document_id.to_string())
            }
            DocumentTarget::RepositoryLink {
                document_id,
                link_id,
            } => ("repository link", format!("{document_id}/{link_id}")),
            DocumentTarget::PlacementPolicy { policy_id } => {
                ("placement policy", policy_id.to_string())
            }
            other => {
                let (kind, id) = match other {
                    DocumentTarget::VaultRevision { user_id, .. }
                    | DocumentTarget::UserKey { user_id, .. } => ("vault", user_id.to_string()),
                    DocumentTarget::MetadataRegistry { document_id, .. }
                    | DocumentTarget::MetadataCreateEvent { document_id, .. }
                    | DocumentTarget::GitRecord { document_id, .. }
                    | DocumentTarget::GitPack { document_id, .. } => {
                        ("document", document_id.to_string())
                    }
                    _ => ("other revision", hex::encode(target.storage_key())),
                };
                let fact = match other {
                    DocumentTarget::VaultRevision { revision_id, .. } => {
                        format!("save {revision_id}").into()
                    }
                    _ => "revisions".into(),
                };
                let row = match other {
                    DocumentTarget::GitPack { .. } => Vec::new(),
                    _ => encoded(&revision)?,
                };
                let held = self.entry(kind, &id, place);
                held.add_row(fact, false, key, &row);
                return Ok(());
            }
        };
        let held = self.entry(kind, &id, place);
        held.place = place;
        held.write_author(&revision);
        Ok(())
    }

    /// Adds the author of a watch, which no shard governs.
    fn add_watcher(&mut self, key: &[u8], value: &[u8]) -> Result<(), RowError> {
        let key = key.strip_prefix(names::WATCH_SUBSCRIPTIONS_KEYSPACE.as_bytes());
        if let Some(key) = key.and_then(|key| key.strip_prefix(&[0])) {
            let change: DocumentChange = decode(value)?;
            let (_, watch) = parse_watch_key(key)?;
            let held = self.entry("watch", &watch.to_string(), Place::Everywhere);
            held.write_author(&change.current);
        }
        Ok(())
    }

    /// Adds a stored copy and looks at its file.
    fn add_copy(&mut self, key: &[u8], location: &BackendLocation) -> Result<(), RowError> {
        let storage = location.backend.to_string();
        let held = self.entry("stored copies", &storage, Place::Node);
        held.count_own("copies", key, &encoded(location)?);
        let copy = short_name(key);
        self.copies.push(copy);
        let is_local = matches!(location.backend, BackendRef::Node(_));
        let is_default = location.backend == BackendRef::node_default();
        let given = (self.request.files_at.clone()).filter(|_| is_default);
        if !is_local || (given.is_none() && !Path::new(&location.root).is_absolute()) {
            let what = "stored copies in a remote storage, whose files were not checked";
            self.find(Weight::Unchecked, what, &storage, &location.to_string());
            return Ok(());
        }
        let root = given.unwrap_or_else(|| PathBuf::from(&location.root));
        let folder = self.folders.entry(root.clone());
        if !*folder.or_insert_with(|| root.is_dir()) {
            let at = root.display().to_string();
            self.find_case(Weight::Unchecked, (NO_FOLDER, &storage), (&at, key));
            return Ok(());
        }
        let file = root.join(location.get_storage_path().map_err(RowError::unreadable)?);
        if let Some(fault) = self.file_fault(&file, location)? {
            self.lost_copies.push(copy);
            let file = file.display().to_string();
            self.find_case(Weight::Lost, (fault, &storage), (&file, key));
        }
        Ok(())
    }

    /// What is wrong with the `file` of `location`, or nothing.
    fn file_fault(
        &mut self,
        file: &Path,
        location: &BackendLocation,
    ) -> Result<Option<&'static str>, BackupError> {
        let size = match std::fs::metadata(file) {
            Ok(found) => found.len(),
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Some(NO_FILE)),
            Err(error) => return Err(error.into()),
        };
        if size != location.stored_size() {
            return Ok(Some("stored copies whose file has another size"));
        }
        if !self.request.hash_files {
            return Ok(None);
        }
        let layout = &location.format.layout;
        if !matches!(layout, StoredLayout::Raw | StoredLayout::Plain(_)) {
            let what = "compressed or encrypted copies, of which only the size was checked";
            let storage = location.backend.to_string();
            self.find(
                Weight::Unchecked,
                what,
                &storage,
                &file.display().to_string(),
            );
            return Ok(None);
        }
        let mut hasher = Hasher::new();
        std::io::copy(&mut File::open(file)?, &mut hasher)?;
        let is_same = location.get_blake3() == Some(&hasher.finalize().as_bytes()[..]);
        Ok((!is_same).then_some("stored copies whose file has another content"))
    }

    fn add_version(&mut self, key: &[u8], version: &BlobVersion) -> Result<(), RowError> {
        let name: VersionKey = decode(key)?;
        self.versions.push(short_name(key));
        let held = self.entry("bucket", &name.bucket, Place::Node);
        held.count_own("versions", key, &encoded(version)?);
        let copy = match &version.state {
            BlobVersionState::Materialized {
                blob_hash,
                backend,
                encoding,
                ..
            } => BlobLocationKey::new(*blob_hash, *encoding, backend.clone()).to_bytes(),
            BlobVersionState::PendingContent { archive, .. } => archive.to_bytes(),
            BlobVersionState::Reference { .. } | BlobVersionState::Deleted => return Ok(()),
        };
        let copy = short_name(&copy);
        let what = if self.copies.binary_search(&copy).is_err() {
            "versions without a stored copy"
        } else if self.lost_copies.binary_search(&copy).is_ok() {
            "versions whose file is gone or damaged"
        } else {
            return Ok(());
        };
        let first = format!("{}, version {}", name.key, name.version_id);
        self.find(Weight::Lost, what, &name.bucket, &first);
        Ok(())
    }

    fn add_head(&mut self, key: &[u8], head: &CurrentVersionPointer) -> Result<(), RowError> {
        let name = BlobHeadKey::from_bytes(key)?;
        let held = self.entry("bucket", &name.bucket, Place::Node);
        held.count_own("current objects", key, &encoded(head)?);
        let version = VersionKey::new(&name.bucket, &name.key, head.version_id).to_bytes()?;
        if self.versions.binary_search(&short_name(&version)).is_err() {
            let what = "objects without their current version";
            self.find(Weight::Lost, what, &name.bucket, &name.key);
        }
        Ok(())
    }

    /// Adds the clock of a graph from a row that describes it.
    fn add_graph(&mut self, key: &[u8], value: &[u8]) -> Result<(), RowError> {
        let (kind, graph) = key.split_first().ok_or_else(too_short)?;
        let Ok(graph) = <[u8; 16]>::try_from(graph) else {
            return Ok(());
        };
        let clock = match kind {
            b'K' => graph_clock(value).map_err(RowError::unreadable)?,
            b'M' => {
                let meta = graph_meta(value).map_err(RowError::unreadable)?;
                self.add_rights(&graph, &meta)?;
                let clock = [&b"K"[..], &graph].concat();
                if (self.node.get(names::CRAQLE_GRAPHS_KEYSPACE, &clock)?).is_some() {
                    return Ok(());
                }
                meta.clock
            }
            _ => return Ok(()),
        };
        self.add_clock(&graph, &clock)
    }

    /// Adds who may read a graph, which only its row of metadata tells.
    fn add_rights(&mut self, graph: &[u8; 16], meta: &GraphMeta) -> Result<(), RowError> {
        let rights = encoded(&meta.policy)?;
        if let Some(held) = self.graph(graph) {
            held.count("graph rights", b"", &rights);
        }
        Ok(())
    }

    fn add_clock(&mut self, graph: &[u8; 16], clock: &VectorClock) -> Result<(), RowError> {
        let mut clock = clock.clone();
        drop_idle(&mut clock);
        let clock = encoded(&clock)?;
        if let Some(held) = self.graph(graph) {
            held.count("graph clock", b"", &clock);
        }
        Ok(())
    }

    fn add_quad(
        &mut self,
        graph: &[u8; 16],
        quad: &[u8],
        mut dots: Vec<Dot>,
    ) -> Result<(), RowError> {
        dots.sort_unstable_by_key(|dot| (dot.actor.0, dot.counter));
        let dots = encoded(&dots)?;
        if let Some(held) = self.graph(graph) {
            held.count("quads", quad, &dots);
        }
        Ok(())
    }

    /// The document of `graph`. The rows of a graph without one are left over.
    fn graph(&mut self, graph: &[u8; 16]) -> Option<&mut Held> {
        let Some(document) = self.graphs.get(graph).cloned() else {
            let what = "rows of graphs without a document";
            self.find(Weight::Left, what, "graph store", &hex::encode(graph));
            return None;
        };
        self.entries.get_mut(&("document", document))
    }

    /// Adds the writes of secrets and notification settings that count here. Every node has to hold
    /// the same ones, and only the author of each can announce it.
    fn add_registers(&mut self) -> Result<(), BackupError> {
        let realm_id = self.config.realm_id;
        let state = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id });
        let state = self.node.get(names::DOCUMENT_STATE_KEYSPACE, &state)?;
        let state = state.and_then(|state| decode::<AdminDocumentState>(&state).ok());
        let view = state.as_ref().map(writer_view).unwrap_or_default();
        let writes = std::mem::take(&mut self.registers);
        for write in counting_writes(&writes, &view).into_values().flatten() {
            let (kind, id) = match &write.target {
                DocumentTarget::OwnerSecret { part, .. } => {
                    ("secret", format!("{} ({part:?})", write.name))
                }
                _ => ("notification setting", write.name.clone()),
            };
            let held = self.entry(kind, &id, Place::Everywhere);
            held.count("content", &write.target.storage_key(), &write.hash);
            match &write.change {
                Some(change) => held.write_author(&change.current),
                None => drop(self.find(Weight::Lost, NO_REVISION, kind, &id)),
            }
        }
        Ok(())
    }

    /// Adds what a row means for the migration, before it starts.
    fn find_told(&mut self, told: &Told) {
        let weight = match told.stops {
            true => Weight::Lost,
            false => Weight::Left,
        };
        self.find(weight, told.what, "this node", &told.id);
    }

    /// Counts a row that no other question is about.
    fn add_other(&mut self, name: &str, kind: Kind, key: &[u8], value: &[u8]) {
        if self.node.form() == Form::New && names::RETIRED_KEYSPACES.contains(&name) {
            let what = "rows with which this release does not start";
            self.find(Weight::Lost, what, name, &hex::encode(key));
        }
        let id = match name {
            name if name.starts_with(names::GRAPH_SPACE_PREFIX) => "graph store",
            name if name.starts_with(names::SYNC_SPACE_PREFIX) => "document sync",
            name => name,
        };
        // The other rows only mark a root as checked.
        let is_root = name == names::SOURCE_ROOT_KEYSPACE && key.len() == ROOT_KEY_BYTES;
        match kind {
            // A mark that the node still has to count something anew.
            Kind::Keep if name == names::NODE_STATS_KEYSPACE && key.starts_with(DIRTY_PREFIX) => {
                let held = self.entry(CHANGED_KEYSPACE, "marks in usage_node_stats", Place::Node);
                held.number("rows", 1);
            }
            Kind::Keep if !MORE_ROWS.contains(&name) => {
                let held = self.entry("keyspace", id, Place::Node);
                held.count_own("rows", key, value);
            }
            Kind::Step(_) if SAME_NUMBER.contains(&name) || is_root => {
                self.entry("keyspace", id, Place::Node).number("rows", 1);
            }
            // The realm writes the rows behind its rights and users anew, once it has decided.
            Kind::Keep | Kind::Rights | Kind::Step(_) | Kind::Drop | Kind::Absent => {
                let held = self.entry(CHANGED_KEYSPACE, id, Place::Node);
                held.number("rows", 1);
            }
        }
    }

    /// Looks for references that lead nowhere, once every row was read.
    fn find_gaps(&mut self) {
        self.list_documents();
        let lists = match self.node.form() {
            Form::Old => 1,
            Form::New => 4,
        };
        let mut found = Vec::new();
        for ((kind, id), held) in &self.entries {
            let has = |fact: &str| held.has(fact);
            let is_held = match &held.place {
                Place::Shard(placement) => self.held.contains(placement),
                Place::Everywhere | Place::Node => true,
            };
            let has_record = has("record");
            let faults = match *kind {
                "group" => vec![
                    (!has_record).then_some((Weight::Lost, "roles without their group")),
                    (!has("rights")).then_some((Weight::Lost, "groups without roles")),
                    (!has("owner")).then_some((Weight::Lost, "groups without an owner")),
                ],
                "bucket" => {
                    vec![(!has_record).then_some((Weight::Lost, "versions without their bucket"))]
                }
                "document" if has_record => vec![
                    (held.place == Place::Node)
                        .then_some((Weight::Lost, "documents whose shard nobody knows")),
                    (is_held && !has("events"))
                        .then_some((Weight::Lost, "documents without an event")),
                    (is_held && !held.is_open && !has("graph clock"))
                        .then_some((Weight::Lost, "documents without a graph")),
                    (held.listed > lists)
                        .then_some((Weight::Left, "documents that a list names twice")),
                ],
                "document" => vec![
                    (held.links > 0)
                        .then_some((Weight::Left, "documents that are gone but have links")),
                    (held.listed > 0 && !held.is_open)
                        .then_some((Weight::Left, "documents that are gone but in a list")),
                ],
                _ => Vec::new(),
            };
            let faults = faults.into_iter().flatten();
            found.extend(faults.map(|(weight, what)| (weight, what, id.clone())));
        }
        for (weight, what, id) in found {
            self.find(weight, what, "this node", &id);
        }
    }

    /// Names the newest event of each live document that its shard does not list, as the migration
    /// and the next start of the node enter it.
    fn list_documents(&mut self) {
        let mut unlisted = Vec::new();
        for ((kind, id), held) in &mut self.entries {
            if *kind != "document" || held.has(NEWEST) || held.has("delete") {
                continue;
            }
            let Some((_, event)) = held.newest else {
                continue;
            };
            held.text(NEWEST, event.to_string());
            let is_held = match &held.place {
                Place::Shard(placement) => self.held.contains(placement),
                Place::Everywhere | Place::Node => false,
            };
            if is_held && !held.is_open {
                unlisted.push(id.clone());
            }
        }
        // The migration enters them, so only a migrated node may not lack one.
        let weight = match self.node.form() {
            Form::Old => Weight::Left,
            Form::New => Weight::Lost,
        };
        for id in unlisted {
            let what = "documents that their shard does not list";
            self.find(weight, what, "this node", &id);
        }
    }

    fn find(&mut self, weight: Weight, what: &'static str, at: &str, first: &str) -> &mut Finding {
        self.find_case(weight, (what, at), (first, first.as_bytes()))
    }

    /// Adds a case with an `id` that stays, although `first` may tell it in other words later.
    fn find_case(
        &mut self,
        weight: Weight,
        (what, at): (&'static str, &str),
        (first, id): (&str, &[u8]),
    ) -> &mut Finding {
        let found = self.findings.entry((what, at.to_string()));
        let found = found.or_insert_with(|| Finding {
            weight,
            what: what.to_string(),
            at: at.to_string(),
            number: 0,
            first: first.to_string(),
            cases: 0,
        });
        found.number += 1;
        found.cases = found.cases.wrapping_add(short_name(id));
        found
    }

    fn entry(&mut self, kind: &'static str, id: &str, place: Place) -> &mut Held {
        let entry = self.entries.entry((kind, id.to_string()));
        entry.or_insert_with(|| Held::new(place))
    }

    fn group(&mut self, group: [u8; 16]) -> &mut Held {
        let group_id = Ulid::from_bytes(group);
        let place = self.place(&DocumentTarget::Group { group_id });
        self.entry("group", &group_id.to_string(), place)
    }

    fn user(&mut self, user_id: UserId) -> &mut Held {
        let place = self.place(&DocumentTarget::User { user_id });
        self.entry("user", &user_id.to_string(), place)
    }

    fn document(&mut self, document: [u8; 16]) -> &mut Held {
        let place = self.document_place(document);
        let document_id = Ulid::from_bytes(document);
        let id = document_id.to_string();
        let graphs = &mut self.graphs;
        let entry = self.entries.entry(("document", id.clone()));
        entry.or_insert_with(|| {
            let graph = MetadataRegistryRecord::graph_iri_for(document_id);
            graphs.insert(graph_key(&graph), id);
            Held::new(place)
        })
    }

    fn document_place(&self, document: [u8; 16]) -> Place {
        let shard = document_shard(&self.config, Ulid::from_bytes(document));
        shard.map_or(Place::Node, Place::Shard)
    }

    fn place(&self, target: &DocumentTarget) -> Place {
        let context = PlacementResolutionContext::default();
        match target_placement_ref(&self.config, target, context) {
            PlacementRef::NIL => Place::Everywhere,
            placement => Place::Shard(placement),
        }
    }
}

/// The finding that names each case, and that no migrated node may have.
pub(super) const NO_DEFINITION: &str = "administrator roles without a recorded definition";
/// The state of every node between `migrate` and the decision of its realm.
pub(super) const NOT_READY: &str = "not ready to start, since the realm has not decided yet \
                                    (`realm export`, `realm decide` and `realm take`)";
/// The first step deletes the facts of a node that name executors or open jobs.
pub(super) const NO_FACTS: &str = "no facts about the node itself (addresses, executors, labels), \
                                   which its next start makes anew";
/// Rows of a node without the first step, which brings them up to date.
pub(super) const OTHER_ROWS: &str = "rows of an unknown form, which were not compared";
pub(super) const ODD_HISTORY: &str =
    "rows of the old history have an unknown form, which stops the migration";
const FIRST_STEP: &str = "The first step changes this folder, and the old release cannot read all of it \
     afterwards. Only a copy from before that step is a way back.\nThe step gives some rows \
     another form. Only `migrate --dry-run` after it names every row that still stops the migration.";
/// The finding that only the old release can solve.
pub(super) const OPEN_CHANGES: &str = "unfinished move of shards";
/// Without it nobody can announce the write to a node that joins later.
const NO_REVISION: &str = "writes without a revision";
/// The findings that the option for another folder can solve.
pub(super) const NO_FILE: &str = "stored copies without their file";
pub(super) const NO_FOLDER: &str = "stored copies whose folder is not there, so none was checked";

/// The databases of a stopped node, open only for reads and locked meanwhile.
enum StoppedNode {
    /// A node before its migration, and whether the first step never ran.
    Old(Box<OldNode>, [u8; 32], bool),
    /// A migrated node, and the release it comes from.
    New(Database, Snapshot, [u8; 32], Release),
}

type NodeRows<'a> = Box<dyn Iterator<Item = Result<(ByteView, ByteView), BackupError>> + 'a>;

impl StoppedNode {
    fn open(request: &CheckRequest) -> Result<Self, BackupError> {
        let root = &request.database_path;
        let main = open_stopped(root, OpenOptions::new().read_only(true))?;
        refuse_newer(stored_layout(&main)?)?;
        let names = main.keyspace_names()?;
        if (names.iter()).any(|name| name.starts_with(names::GRAPH_SPACE_PREFIX)) {
            let (node, snapshot) = (node_id(&main)?, main.snapshot());
            let rows = main.existing_keyspace(names::NODE_STATE_KEYSPACE)?;
            let source = rows
                .map(|rows| snapshot.get(&rows, SOURCE_ROW))
                .transpose()?;
            let release = Release::noted(source.flatten().as_deref())?;
            return Ok(Self::New(main, snapshot, node, release));
        }
        let is_untouched = stored_layout(&main)?.is_none();
        if !is_untouched {
            check_form(&main, root)?;
        }
        let node = node_id(&main)?;
        let craqle = (request.craqle_path.clone()).unwrap_or_else(|| root.join("craqle"));
        let sync = (request.sync_path.clone()).unwrap_or_else(|| root.join("document-sync"));
        let mut old = OldNode::open(main, &sync, &craqle.join("store"))?;
        old.release = Release::of(&old, request.release)?;
        Ok(Self::Old(Box::new(old), node, is_untouched))
    }

    fn form(&self) -> Form {
        match self {
            Self::Old(..) => Form::Old,
            Self::New(..) => Form::New,
        }
    }

    fn id(&self) -> &[u8; 32] {
        match self {
            Self::Old(_, node, _) | Self::New(_, _, node, _) => node,
        }
    }

    fn release(&self) -> Release {
        match self {
            Self::Old(old, ..) => old.release,
            Self::New(.., release) => *release,
        }
    }

    /// What a row of an old node means for its migration.
    fn tell_row(&self, name: &str, key: &[u8], value: &[u8]) -> Result<Vec<Told>, RowError> {
        match self {
            Self::Old(old, ..) => {
                let mut told = tell_row(old, name, key, value)?;
                if old.release == Release::Alpha232 && !is_left(old.release, name, key, value) {
                    told.push(Told {
                        what: ODD_HISTORY,
                        stops: true,
                        id: format!("{} in {name}", hex::encode(key)),
                    });
                }
                Ok(told)
            }
            Self::New(..) => Ok(Vec::new()),
        }
    }

    fn is_untouched(&self) -> bool {
        matches!(self, Self::Old(_, _, true))
    }

    fn names(&self) -> Result<Vec<String>, BackupError> {
        match self {
            Self::Old(old, ..) => old.names(),
            Self::New(database, ..) => Ok(database.keyspace_names()?),
        }
    }

    fn get(&self, name: &str, key: &[u8]) -> Result<Option<ByteView>, BackupError> {
        match self {
            Self::Old(old, ..) => old.get(name, key),
            Self::New(database, snapshot, ..) => match database.existing_keyspace(name)? {
                Some(rows) => Ok(snapshot.get(&rows, key)?),
                None => Ok(None),
            },
        }
    }

    /// The rows of the keyspace `name`, read from the database as the caller asks for them.
    fn rows<'a>(&'a self, name: &'a str) -> Result<NodeRows<'a>, BackupError> {
        Ok(match self {
            Self::Old(old, ..) => Box::new(old.rows(name)?),
            Self::New(database, snapshot, ..) => {
                let rows = database.existing_keyspace(name)?;
                let rows = rows.map(|rows| snapshot.iter(&rows));
                Box::new((rows.into_iter().flatten()).map(|row| Ok(row.into_inner()?)))
            }
        })
    }
}

/// The row behind the text a document shows: the event it began with, the last event, the text and
/// whether the graph has made it.
type ShownState = (Option<(u64, Ulid)>, Ulid, Option<MetadataRawRevision>, bool);

/// What the node holds of one group, document, bucket and so on.
struct Held {
    place: Place,
    /// The name of a fact, whether it is about this node alone, and the fact.
    facts: Vec<(Cow<'static, str>, bool, Fact)>,
    links: u64,
    listed: u8,
    /// Whether the node still has to enter the document or to build its graph.
    is_open: bool,
    /// The time and id of the newest event in the log of a document.
    newest: Option<(u64, Ulid)>,
}

enum Fact {
    /// The number of rows and one sum over all of them, in any order.
    Rows(u64, u128),
    Number(u64),
    Text(String),
}

impl Held {
    fn new(place: Place) -> Self {
        Self {
            place,
            facts: Vec::new(),
            links: 0,
            listed: 0,
            is_open: false,
            newest: None,
        }
    }

    fn has(&self, fact: &str) -> bool {
        self.facts.iter().any(|(name, ..)| *name == fact)
    }

    /// Adds one row to a fact that is the same on every node with the entry.
    fn count(&mut self, name: &'static str, key: &[u8], value: &[u8]) {
        self.add_row(Cow::Borrowed(name), false, key, value);
    }

    /// Adds one row to a fact about this node alone.
    fn count_own(&mut self, name: &'static str, key: &[u8], value: &[u8]) {
        self.add_row(Cow::Borrowed(name), true, key, value);
    }

    fn add_row(&mut self, name: Cow<'static, str>, is_own: bool, key: &[u8], value: &[u8]) {
        let hash = row_hash(key, value);
        match self.fact(&name) {
            Some(Fact::Rows(rows, sum)) => {
                *rows += 1;
                *sum = sum.wrapping_add(hash);
            }
            _ => self.facts.push((name, is_own, Fact::Rows(1, hash))),
        }
    }

    fn number(&mut self, name: &'static str, more: u64) {
        match self.fact(name) {
            Some(Fact::Number(number)) => *number += more,
            _ => self.facts.push((name.into(), true, Fact::Number(more))),
        }
    }

    fn text(&mut self, name: &'static str, text: String) {
        self.facts.push((name.into(), false, Fact::Text(text)));
    }

    /// Tells which node wrote the newest revision, since only that one can announce it.
    fn write_author(&mut self, revision: &DocumentSyncRevision) {
        self.text(NEWEST, revision.event_id.to_string());
        self.text(AUTHOR, revision.actor.to_string());
    }

    fn fact(&mut self, name: &str) -> Option<&mut Fact> {
        let mut facts = self.facts.iter_mut();
        let found = facts.find(|(found, ..)| *found == name);
        found.map(|(_, _, fact)| fact)
    }

    fn into_entry(mut self, kind: &str, id: String) -> Entry {
        if self.links > 0 {
            self.number("links", self.links);
        }
        let (mut facts, mut own) = (BTreeMap::new(), BTreeMap::new());
        for (name, is_own, fact) in self.facts {
            let text = match fact {
                Fact::Rows(rows, sum) => format!("{rows} {sum:032x}"),
                Fact::Number(number) => number.to_string(),
                Fact::Text(text) => text,
            };
            let facts = if is_own { &mut own } else { &mut facts };
            facts.insert(name.into_owned(), text);
        }
        Entry {
            kind: kind.to_string(),
            id,
            place: self.place,
            facts,
            own,
        }
    }
}

/// The time and id of an event, its content and the state in it.
type ReadEvent = ((u64, Ulid), Vec<u8>, Option<Vec<u8>>);

/// The content of an event is the same for both forms: the new one gives the kinds of events other
/// numbers. Only the new one has a state for an edit from before release 3.0.0-alpha.134.
fn read_event(form: Form, key: &[u8], value: &[u8]) -> Result<ReadEvent, RowError> {
    type Head = (Ulid, MetadataRegistryRecord, UserId, NodeId);
    let (mut head, rest) = postcard::take_from_bytes::<Head>(value)?;
    let (number, payload) = rest.split_first().ok_or_else(too_short)?;
    let (event_id, document_id) = (head.0, head.1.document_id);
    let revision = (head.1.updated_at_ms, event_id);
    let kind = match (form, number) {
        (_, 0) => "scaffold",
        (_, 1) => "RO-Crate",
        (Form::Old, 5) | (Form::New, 2) => "change",
        // The migration makes a checkpoint of an edit from before release 3.0.0-alpha.134.
        (Form::Old, 2..=4 | 6) | (Form::New, 3) => "checkpoint",
        _ => {
            let error = format!("no event has the kind {number}");
            return Err(RowError::Unreadable(error));
        }
    };
    let expected = match form == Form::New && *number < 2 {
        true => create_event_key(document_id),
        false => document_event_key(document_id, event_id),
    };
    if key != expected.as_ref() {
        return Err(RowError::unreadable("its key names another event"));
    }
    // The first edit of an old form takes the readers of the entry, which is compared by itself.
    if kind == "checkpoint" && !head.2.is_nil() {
        head.1.public = false;
    }
    let mut content = encoded(&(head, kind))?;
    let state = match (kind, form, number) {
        ("checkpoint", Form::New, _) | (_, Form::Old, 6) => Some(read_state(payload)?),
        // The old node has the graph itself to compare.
        ("checkpoint", Form::Old, _) => None,
        _ => {
            content.extend_from_slice(payload);
            None
        }
    };
    Ok((revision, content, state))
}

/// Reads a row that the first step of the migration makes longer by `added` empty fields, if that
/// step never ran.
fn decode_short<T: DeserializeOwned>(
    value: &[u8],
    added: usize,
    is_untouched: bool,
) -> Result<T, RowError> {
    decode(value).or_else(|error| match is_untouched {
        true => decode(&[value, &vec![0; added]].concat()).map_err(|_| error),
        false => Err(error),
    })
}

/// The settings without the ended moves of shards and the maps that only those name, since each node
/// clears both away by itself.
fn lasting(config: &RealmConfigDocument) -> RealmConfigDocument {
    let mut config = config.clone();
    config
        .placement_transitions
        .retain(|change| !change.is_terminal());
    let targets = config.placement_transitions.iter();
    let targets = targets.map(|change| change.plan.target_map_epoch);
    let active = config.placement_activations.iter();
    let active = active.map(|activation| activation.candidate_map_epoch);
    let used: BTreeSet<_> = (targets.chain(active).chain(config.newest_map_epoch())).collect();
    config
        .candidate_maps
        .retain(|map| used.contains(&map.epoch));
    config
}

/// Shard numbers in short: `0-5 7`.
fn tell_ranges(numbers: BTreeSet<u32>) -> String {
    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for number in numbers {
        match ranges.last_mut() {
            Some((_, last)) if *last + 1 == number => *last = number,
            _ => ranges.push((number, number)),
        }
    }
    let ranges = ranges.iter().map(|(first, last)| match first == last {
        true => first.to_string(),
        false => format!("{first}-{last}"),
    });
    ranges.collect::<Vec<_>>().join(" ")
}

/// An actor without a change only tells which node made the graph.
fn drop_idle(clock: &mut VectorClock) {
    clock.0.retain(|_, counter| *counter > 0);
}

/// The state of a graph in the `payload` of a checkpoint, as every equal holder makes it of an edit
/// from before release 3.0.0-alpha.134, and the time of the edit.
fn read_state(payload: &[u8]) -> Result<Vec<u8>, RowError> {
    let mut state: (Option<GraphReplicaSnapshot>, u64) = decode(payload)?;
    if let Some(state) = &mut state.0 {
        drop_idle(&mut state.clock);
    }
    encoded(&state)
}

/// The dots of a quad: a list as postcard writes it, or `D` and 40 bytes for each dot.
fn read_dots(value: &[u8]) -> Result<Vec<Dot>, RowError> {
    let Some(dots) = value.strip_prefix(b"D") else {
        return decode(value);
    };
    let (dots, []) = dots.as_chunks::<40>() else {
        return Err(RowError::unreadable("its dots have an odd length"));
    };
    let dots = dots.iter().map(|dot| {
        let (actor, counter) = dot.split_first_chunk::<32>().ok_or_else(too_short)?;
        let counter = counter.first_chunk().ok_or_else(too_short)?;
        Ok(Dot {
            actor: craqle::ActorId(*actor),
            counter: u64::from_be_bytes(*counter),
        })
    });
    dots.collect()
}

/// The id that the graph store gives the graph `iri`.
fn graph_key(iri: &str) -> [u8; 16] {
    let text = format!("craqle-term/v1\0<{iri}>");
    short_hash(Hasher::new().update(text.as_bytes()))
}

/// The value as this release writes it, which orders each map.
fn encoded(value: &impl Serialize) -> Result<Vec<u8>, RowError> {
    Ok(postcard::to_allocvec(value)?)
}

pub(super) fn row_hash(key: &[u8], value: &[u8]) -> u128 {
    let mut hasher = Hasher::new();
    // The length tells `ab` with `c` from `a` with `bc`.
    hasher.update(&(key.len() as u64).to_be_bytes());
    hasher.update(key);
    hasher.update(value);
    u128::from_be_bytes(short_hash(&hasher))
}

/// Eight bytes for a key, so 20 million of them take 160 MB. That two of so many are the same and
/// hide a gap happens once in 90,000 nodes of this size.
fn short_name(key: &[u8]) -> u64 {
    u64::from_be_bytes(short_hash(Hasher::new().update(key)))
}

fn short_hash<const BYTES: usize>(hasher: &Hasher) -> [u8; BYTES] {
    let mut hash = [0; BYTES];
    hasher.finalize_xof().fill(&mut hash);
    hash
}

fn id_bytes(key: &[u8]) -> Result<[u8; 16], RowError> {
    let id = key.try_into();
    id.map_err(|_| RowError::unreadable("its key is no id"))
}

fn too_short() -> RowError {
    RowError::unreadable("it is too short")
}

#[cfg(test)]
#[path = "check_tests.rs"]
mod tests;
