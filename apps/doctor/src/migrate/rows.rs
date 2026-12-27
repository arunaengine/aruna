//! Reads the rows of the old node, writes the new ones and counts both, so that no row gets lost
//! without a reason.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::compare::OpenShards;
use super::kinds::{Kind, kind_in};
use super::later_rows::{self, Told};
use super::old_copy::{OldCopy, database_bytes};
use super::release::Release;
use super::{OLD_CACHE, PREPARED_LAYOUT, check_form, first, sync_store};
use crate::bundle::node_id;
use crate::migrate::refused;
use crate::repair::node_layout::{open_stopped, stored_layout};
use crate::repair::node_state;
use aruna_core::credential_encryption::{CredentialEncryptionKey, open_bytes, seal_bytes};
use aruna_core::errors::ConversionError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{GRAPH_SPACE_PREFIX, REALM_CONFIG_KEYSPACE, SYNC_SPACE_PREFIX};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::{Key, KeySpace, Value};
use aruna_ops_identity::migrated::DecisionError;
use aruna_ops_identity::migrated::part::OpenChange;
use aruna_storage::storage::sealing::row_aad;
use blake3::Hasher;
use byteview::ByteView;
use commonstorage::backup::{BackupError, RowWriter};
use commonstorage::{Database, Durability, KeyspaceOptions, OpenOptions, Readable, Snapshot};
use iroh::SecretKey;
use irokle::TopicId;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// One pass over the rows of the old node.
pub(super) struct Run<'a> {
    pub(super) old: &'a OldNode,
    pub(super) new: NewRows,
    /// The shards whose holders differ. Without a list nobody compared, and each one counts as open.
    pub(super) open_shards: Option<&'a OpenShards>,
    pub(super) counts: Vec<RowCount>,
    /// Changes of rights that did not reach every node, for the decision over the realm.
    pub(super) open_changes: Vec<OpenChange>,
    /// What the operator has to know, though the run goes on.
    pub(super) notes: Vec<String>,
    /// Why the node cannot be migrated.
    pub(super) problems: Vec<String>,
    /// How many deletions it announces though nobody looked whether another node has the dataset.
    pub(super) unseen: u64,
    /// What rows of the later release mean for the operator, by its text.
    pub(super) told: BTreeMap<&'static str, Vec<Told>>,
}

impl<'a> Run<'a> {
    pub(super) fn new(old: &'a OldNode, new: NewRows) -> Self {
        Self {
            old,
            new,
            open_shards: None,
            counts: Vec::new(),
            open_changes: Vec::new(),
            notes: Vec::new(),
            problems: Vec::new(),
            unseen: 0,
            told: BTreeMap::new(),
        }
    }

    /// Gives every row of the old keyspace `name` to `visit`, which writes what becomes of it and
    /// answers that. A row that `visit` cannot read is counted, and the run goes on.
    pub(super) fn each_row(
        &mut self,
        name: &str,
        mut visit: impl FnMut(&mut NewRows, &[u8], &[u8]) -> Result<Fate, RowError>,
    ) -> Result<(), BackupError> {
        let mut count = RowCount::new(name);
        let old = self.old;
        for row in old.rows(name)? {
            let (key, value) = row?;
            count.read += 1;
            let told = later_rows::tell_row(old, name, &key, &value);
            let fate = told.and_then(|told| {
                for told in told {
                    self.told.entry(told.what).or_default().push(told);
                }
                visit(&mut self.new, &key, &value)
            });
            match fate {
                Ok(Fate::Kept) => count.kept += 1,
                Ok(Fate::Unread) => count.unread += 1,
                Ok(Fate::Rewritten) => count.rewritten += 1,
                Ok(Fate::Dropped) => count.dropped += 1,
                Err(RowError::Stopped(error)) => return Err(error),
                Err(RowError::Unreadable(error)) => {
                    count.unreadable += 1;
                    let first = || format!("{}: {error}", hex::encode(&key));
                    count.first_error.get_or_insert_with(first);
                }
            }
        }
        self.counts.push(count);
        Ok(())
    }
}

/// The three databases of the stopped node, open only for reads. The names of the keyspaces of the
/// document sync and graph databases begin with their prefix in one database.
pub(super) struct OldNode {
    stores: [(&'static str, Database, Snapshot); 3],
    /// Holds the files of the databases, which go after them.
    _copy: Option<OldCopy>,
    /// Opens the rows that the node seals at rest.
    row_key: CredentialEncryptionKey,
    pub(super) node: NodeId,
    pub(super) release: Release,
    pub(super) realm: RealmId,
    config: OnceLock<RealmConfigDocument>,
    /// Topics of the old history that nobody needs, so nothing about them is told.
    pub(super) left_topics: BTreeSet<TopicId>,
    /// What rows told that the first steps deleted, if these steps ran.
    pub(super) told_first: Option<Vec<Told>>,
}

/// Where the three databases of a stopped node lie.
pub(super) struct OldFolders {
    pub(super) main: PathBuf,
    pub(super) sync: PathBuf,
    pub(super) graph: PathBuf,
}

impl OldFolders {
    /// The folders of the node in `main`, unless its settings named others.
    pub(super) fn new(main: &Path, craqle: Option<&PathBuf>, sync: Option<&PathBuf>) -> Self {
        let craqle = craqle.cloned().unwrap_or_else(|| main.join("craqle"));
        Self {
            main: main.to_path_buf(),
            sync: sync.cloned().unwrap_or_else(|| main.join("document-sync")),
            graph: craqle.join("store"),
        }
    }
}

impl OldNode {
    /// Copies the databases in `folders` into a folder in `beside`, runs the first steps there if
    /// this node lacks them, and opens the copy as one of the release `named` or shown by its rows.
    /// `check_space` gets the bytes that this needs and those of the old rows. `abandon` lets the
    /// steps leave attempts on outside executors behind.
    pub(super) fn copied(
        folders: &OldFolders,
        beside: &Path,
        (named, abandon): (Option<Release>, bool),
        check_space: impl FnOnce(u64, u64) -> Result<(), BackupError>,
    ) -> Result<(Self, Option<first::MigrateOutput>), BackupError> {
        let OldFolders { main, sync, graph } = folders;
        let copy = OldCopy::plan(&[main, sync, graph], beside)?;
        let (rows, graphs) = (database_bytes(main)?, database_bytes(graph)?);
        // The first steps can write every row of the node anew.
        check_space(copy.copied_bytes + rows, rows + graphs)?;
        copy.fill()?;
        let place = copy.place(main);
        let options = || OpenOptions::new().read_only(true).cache_bytes(OLD_CACHE);
        let mut database = open_stopped(&place, options())?;
        check_form(&database, main)?;
        // Read before the first steps, which need an identity too.
        node_id(&database)?;
        let (mut output, mut told) = (None, None);
        if stored_layout(&database)?.is_none_or(|layout| layout < PREPARED_LAYOUT) {
            if place == *main {
                return Err(refused(format!(
                    "{} has a database that no old release had",
                    main.display()
                )));
            }
            let mut before = Self::open(database, &copy.place(sync), &copy.place(graph))?;
            before.release = Release::of(&before, named)?;
            told = Some((before.release, later_rows::tell_first(&before)?));
            drop(before);
            let history = open_stopped(copy.place(sync), OpenOptions::new().read_only(true))?;
            let holds_topic = |topic: &TopicId| sync_store::holds_topic(&history, topic);
            let steps = first::run_steps(&place, holds_topic, abandon);
            output = Some(steps.map_err(|error| refused(error.to_string()))?);
            database = open_stopped(&place, options())?;
        }
        let mut node = Self::open(database, &copy.place(sync), &copy.place(graph))?;
        match told {
            Some((release, told)) => (node.release, node.told_first) = (release, Some(told)),
            None => node.release = Release::of(&node, named)?,
        }
        if let Some(output) = &output {
            node.left_topics = output.info_topics.iter().copied().collect();
        }
        node._copy = Some(copy);
        Ok((node, output))
    }

    pub(super) fn open(main: Database, sync: &Path, graph: &Path) -> Result<Self, BackupError> {
        let open = |folder| open_stopped(folder, OpenOptions::new().read_only(true));
        let (sync, graph) = (open(sync)?, open(graph)?);
        let state = node_state(&main)?;
        let state = state.ok_or_else(|| refused("the node has no identity".to_string()))?;
        let stores = [
            (SYNC_SPACE_PREFIX, sync),
            (GRAPH_SPACE_PREFIX, graph),
            ("", main),
        ];
        Ok(Self {
            stores: stores.map(|(prefix, store)| {
                let snapshot = store.snapshot();
                (prefix, store, snapshot)
            }),
            row_key: CredentialEncryptionKey::derive(&state.net_secret_key),
            node: SecretKey::from_bytes(&state.net_secret_key).public(),
            release: Release::Alpha159,
            realm: state.realm_id,
            config: OnceLock::new(),
            left_topics: BTreeSet::new(),
            told_first: None,
            _copy: None,
        })
    }

    pub(super) fn kind_of(&self, name: &str) -> Option<Kind> {
        kind_in(self.release, name)
    }

    /// The settings of the realm, which are read once.
    pub(super) fn config(&self) -> Result<&RealmConfigDocument, RowError> {
        if let Some(config) = self.config.get() {
            return Ok(config);
        }
        let stored = self.get(REALM_CONFIG_KEYSPACE, self.realm.as_bytes())?;
        let stored = stored.ok_or_else(|| RowError::unreadable("the realm has no settings"))?;
        let config = decode(&stored)?;
        Ok(self.config.get_or_init(|| config))
    }

    /// The names of all keyspaces, those of the node database first.
    pub(super) fn names(&self) -> Result<Vec<String>, BackupError> {
        let mut names = Vec::new();
        for (prefix, store, _) in self.stores.iter().rev() {
            let stored = store.keyspace_names()?;
            names.extend(stored.iter().map(|name| format!("{prefix}{name}")));
        }
        Ok(names)
    }

    /// The value at `key` of the keyspace `name`, if there is one.
    pub(super) fn get(&self, name: &str, key: &[u8]) -> Result<Option<ByteView>, BackupError> {
        let (store, snapshot, name) = self.find(name);
        match store.existing_keyspace(name)? {
            Some(rows) => Ok(snapshot.get(&rows, key)?),
            None => Ok(None),
        }
    }

    /// The plain value of a row that the node sealed for its keyspace and key.
    pub(super) fn open_sealed(
        &self,
        name: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<Vec<u8>, RowError> {
        open_bytes(&self.row_key, value, &row_aad(name, key)).map_err(RowError::unreadable)
    }

    /// Seals a changed value for its row, as [`Self::open_sealed`] opens it.
    pub(super) fn seal(&self, name: &str, key: &[u8], plain: &[u8]) -> Result<Vec<u8>, RowError> {
        let sealed = seal_bytes(&self.row_key, plain, &row_aad(name, key), rand::random());
        sealed.map_err(RowError::unreadable)
    }

    pub(super) fn holds_rows(&self, name: &str) -> Result<bool, BackupError> {
        Ok(self.rows(name)?.next().transpose()?.is_some())
    }

    /// The highest number a row can hold that its database gave out.
    pub(super) fn sequence(&self) -> Result<u64, BackupError> {
        let mut highest = 0;
        for (_, store, _) in &self.stores {
            highest = highest.max(store.sequence()?);
        }
        Ok(highest)
    }

    /// The rows of the keyspace `name` in the order of their keys.
    pub(super) fn rows(
        &self,
        name: &str,
    ) -> Result<impl Iterator<Item = Result<(ByteView, ByteView), BackupError>>, BackupError> {
        let (store, snapshot, name) = self.find(name);
        let rows = store.existing_keyspace(name)?;
        let rows = rows.map(|rows| snapshot.iter(&rows));
        Ok(rows.into_iter().flatten().map(|row| Ok(row.into_inner()?)))
    }

    fn find<'a>(&self, name: &'a str) -> (&Database, &Snapshot, &'a str) {
        let [sync, graph, main] = &self.stores;
        for (prefix, store, snapshot) in [sync, graph] {
            if let Some(name) = name.strip_prefix(prefix) {
                return (store, snapshot, name);
            }
        }
        (&main.1, &main.2, name)
    }
}

/// The rows of the new node. Without a database they are only counted.
pub(super) struct NewRows {
    target: Option<Database>,
    spaces: BTreeMap<String, (Option<RowWriter>, Tally)>,
}

impl NewRows {
    pub(super) fn counted() -> Self {
        let spaces = BTreeMap::new();
        let target = None;
        Self { target, spaces }
    }

    /// Writes to `target`, which holds no row and which nobody else writes to.
    pub(super) fn stored(target: Database) -> Self {
        Self {
            target: Some(target),
            ..Self::counted()
        }
    }

    /// Writes one row. A key that was written before is found when the rows are compared.
    pub(super) fn write(
        &mut self,
        name: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), BackupError> {
        if !self.spaces.contains_key(name) {
            let open = |target: &Database| -> Result<_, BackupError> {
                let rows = target.keyspace(name, KeyspaceOptions::default())?;
                Ok(RowWriter::new(target, rows))
            };
            let writer = self.target.as_ref().map(open).transpose()?;
            self.spaces
                .insert(name.to_string(), (writer, Tally::default()));
        }
        if let Some((writer, tally)) = self.spaces.get_mut(name) {
            tally.add(key, value);
            if let Some(writer) = writer {
                writer.insert(key, value)?;
            }
        }
        Ok(())
    }

    /// Writes a row that the code of the node made.
    pub(super) fn write_entry(
        &mut self,
        (space, key, value): (KeySpace, Key, Value),
    ) -> Result<(), BackupError> {
        self.write(space, &key, &value)
    }

    /// Syncs and closes the new database, and answers what it has to hold.
    pub(super) fn finish(self) -> Result<Vec<Written>, BackupError> {
        let mut written = Vec::new();
        for (name, (writer, tally)) in self.spaces {
            writer.map_or(Ok(()), RowWriter::finish)?;
            written.push(Written::new(name, tally));
        }
        if let Some(target) = self.target {
            target.sync(Durability::SyncAll)?;
        }
        Ok(written)
    }
}

/// What became of the rows of one old keyspace. Every row that was read has its place in one of
/// the other numbers.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub(super) struct RowCount {
    pub(super) name: String,
    read: u64,
    pub(super) kept: u64,
    /// Kept without a look at the value.
    unread: u64,
    rewritten: u64,
    dropped: u64,
    unreadable: u64,
    /// The key and the error of the first unreadable row.
    #[serde(skip)]
    first_error: Option<String>,
}

impl RowCount {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            ..Self::default()
        }
    }

    pub(super) fn problem(&self) -> Option<String> {
        let first = self.first_error.as_ref()?;
        let (unreadable, name) = (self.unreadable, &self.name);
        Some(format!(
            "{unreadable} rows of the keyspace {name} have an unknown form, the first one is \
             {first}"
        ))
    }
}

/// The rows of one new keyspace in short.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct Written {
    name: String,
    rows: u64,
    hash: String,
}

impl Written {
    fn new(name: String, tally: Tally) -> Self {
        Self {
            name,
            rows: tally.rows,
            hash: hex::encode(tally.sum),
        }
    }
}

/// Counts the rows of every keyspace of `database` that holds some, in the order of their names.
pub(super) fn count_written(database: &Database) -> Result<Vec<Written>, BackupError> {
    let snapshot = database.snapshot();
    let mut written = Vec::new();
    let mut names = database.keyspace_names()?;
    names.sort();
    for name in names {
        let rows = database.keyspace(&name, KeyspaceOptions::default())?;
        let mut tally = Tally::default();
        for row in snapshot.iter(&rows) {
            let (key, value) = row.into_inner()?;
            tally.add(&key, &value);
        }
        if tally.rows > 0 {
            written.push(Written::new(name, tally));
        }
    }
    Ok(written)
}

/// A count and a hash of rows in any order.
#[derive(Default)]
struct Tally {
    rows: u64,
    sum: [u8; 32],
}

impl Tally {
    fn add(&mut self, key: &[u8], value: &[u8]) {
        let mut hasher = Hasher::new();
        // The length tells `ab` with `c` from `a` with `bc`.
        hasher.update(&(key.len() as u64).to_be_bytes());
        hasher.update(key);
        hasher.update(value);
        self.rows += 1;
        for (sum, byte) in self.sum.iter_mut().zip(hasher.finalize().as_bytes()) {
            *sum ^= byte;
        }
    }
}

/// What became of an old row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fate {
    Kept,
    /// Kept without a look at the value, since this command does not know its form.
    Unread,
    Rewritten,
    Dropped,
}

/// Why an old row has no fate.
#[derive(Debug, thiserror::Error)]
pub(super) enum RowError {
    /// Nobody knows this form, or the row contradicts another one.
    #[error("{0}")]
    Unreadable(String),
    /// The run cannot go on.
    #[error(transparent)]
    Stopped(#[from] BackupError),
}

impl RowError {
    pub(super) fn unreadable(reason: impl ToString) -> Self {
        Self::Unreadable(reason.to_string())
    }
}

impl From<ConversionError> for RowError {
    fn from(error: ConversionError) -> Self {
        Self::unreadable(error)
    }
}

impl From<DecisionError> for RowError {
    fn from(error: DecisionError) -> Self {
        Self::unreadable(error)
    }
}

impl From<postcard::Error> for RowError {
    fn from(error: postcard::Error) -> Self {
        Self::unreadable(error)
    }
}

/// Reads a stored value that holds a `T` and nothing after it.
pub(super) fn decode<T: DeserializeOwned>(value: &[u8]) -> Result<T, RowError> {
    match postcard::take_from_bytes(value)? {
        (row, []) => Ok(row),
        (_, rest) => Err(RowError::unreadable(format!(
            "{} bytes follow its value",
            rest.len()
        ))),
    }
}
