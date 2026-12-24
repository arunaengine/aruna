//! Compares the files that `check` wrote: those of the nodes of one realm with each other, and that
//! of a node with the one from before its migration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::check::{CHANGED_KEYSPACE, NO_DEFINITION, NO_FILE, NO_FOLDER, OPEN_CHANGES, row_hash};
use crate::error::CliError;
use crate::merge::refused;
use aruna_core::placement::cover::ShardSet;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use commonstorage::backup::BackupError;
use serde::{Deserialize, Serialize, Serializer};
use std::collections::BTreeMap;
use std::fmt::{self, Display, Formatter};
use std::fs::File;
use std::io::{BufRead, BufReader, Lines, Write};
use std::path::{Path, PathBuf};
use ulid::Ulid;

/// The facts that tell who can announce an entry.
pub(super) const NEWEST: &str = "newest event";
pub(super) const AUTHOR: &str = "author";
/// A file of `check`, read entry by entry.
struct NodeFile {
    name: String,
    line: NodeLine,
    lines: Lines<BufReader<File>>,
    next: Option<Entry>,
    findings: Vec<Finding>,
}

impl NodeFile {
    fn open(path: &Path) -> Result<Self, BackupError> {
        let name = path.file_stem().unwrap_or(path.as_os_str());
        let mut file = Self {
            name: name.to_string_lossy().into_owned(),
            line: NodeLine::default(),
            lines: BufReader::new(File::open(path)?).lines(),
            next: None,
            findings: Vec::new(),
        };
        let Line::Node(line) = file.read_line()? else {
            return Err(file.odd("it does not begin with a node"));
        };
        file.line = line;
        file.advance()?;
        Ok(file)
    }

    fn name(&self) -> Option<EntryName> {
        self.next.as_ref().map(Entry::name)
    }

    /// The next entry, if it is the one of `name`.
    fn take(&mut self, name: &EntryName) -> Result<Option<Entry>, BackupError> {
        if self.name().as_ref() != Some(name) {
            return Ok(None);
        }
        let entry = self.next.take();
        self.advance()?;
        if self.name().is_some_and(|next| next <= *name) {
            return Err(self.odd("its entries are not in order"));
        }
        Ok(entry)
    }

    /// Reads up to the next entry, or to the end.
    fn advance(&mut self) -> Result<(), BackupError> {
        loop {
            match self.read_line()? {
                Line::Entry(entry) => {
                    self.next = Some(entry);
                    return Ok(());
                }
                Line::Finding(finding) => self.findings.push(finding),
                Line::Kind(_) | Line::Shard(_) => {}
                Line::Node(_) => return Err(self.odd("it holds two nodes")),
                Line::End => return Ok(()),
            }
        }
    }

    fn read_line(&mut self) -> Result<Line, BackupError> {
        let Some(line) = self.lines.next().transpose()? else {
            return Err(self.odd("its end is missing, so `check` did not finish"));
        };
        let line = serde_json::from_str(&line);
        line.map_err(|error| self.odd(&format!("a line is unreadable: {error}")))
    }

    fn odd(&self, reason: &str) -> BackupError {
        refused(format!("{} is no result of `check`: {reason}", self.name))
    }
}

/// One line of the file that `check` writes. The node comes first, then its entries in the order of
/// kind and id, then everything else.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Line {
    Node(NodeLine),
    Entry(Entry),
    Finding(Finding),
    /// The sums are for people. `compare` reads the entries.
    Kind(KindSum),
    Shard(ShardSum),
    /// A file without it is not complete.
    End,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct NodeLine {
    pub(super) realm: String,
    pub(super) node: String,
    pub(super) form: Form,
    /// The nodes that hold documents by the settings of the realm.
    pub(super) realm_nodes: Vec<String>,
    /// The shards of each node by the settings that this node has.
    pub(super) holders: BTreeMap<String, ShardSet>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Form {
    /// Release 3.0.0-alpha.159 after the first step.
    #[default]
    Old,
    New,
}

impl Display for Form {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Old => "before the migration",
            Self::New => "after the migration",
        })
    }
}

/// What a node holds of one group, document, bucket and so on.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Entry {
    pub(super) kind: String,
    pub(super) id: String,
    pub(super) place: Place,
    /// Equal on every node that has to hold the entry. Rows are their number and one sum over all.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) facts: BTreeMap<String, String>,
    /// Only about this node.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) own: BTreeMap<String, String>,
}

impl Entry {
    fn name(&self) -> EntryName {
        EntryName {
            kind: self.kind.clone(),
            id: self.id.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct EntryName {
    kind: String,
    id: String,
}

impl Display for EntryName {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.kind, self.id)
    }
}

/// Which nodes have to hold an entry.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Place {
    Everywhere,
    Shard(PlacementRef),
    Node,
}

/// References of one node that lead nowhere, or something it could not look at.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Finding {
    pub(super) weight: Weight,
    pub(super) what: String,
    pub(super) at: String,
    pub(super) number: u64,
    pub(super) first: String,
}

impl Display for Finding {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Self {
            what,
            at,
            number,
            first,
            ..
        } = self;
        let link = match what.as_str() {
            NO_DEFINITION => ": ",
            _ => ", the first is ",
        };
        write!(f, "{at}: {number} {what}{link}{first}")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Weight {
    /// Something is missing.
    Lost,
    Unchecked,
    /// A row too many, which harms nobody.
    Left,
}

/// All entries of one kind in short, over the facts that nodes have in common.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct KindSum {
    kind: String,
    entries: u64,
    #[serde(serialize_with = "write_sum", skip_deserializing)]
    sum: u128,
}

impl KindSum {
    pub(super) fn add(kinds: &mut BTreeMap<String, Self>, entry: &Entry) {
        let kind = kinds.entry(entry.kind.clone()).or_default();
        kind.kind.clone_from(&entry.kind);
        kind.entries += 1;
        for (name, fact) in &entry.facts {
            let name = format!("{}/{name}", entry.id);
            kind.sum ^= row_hash(name.as_bytes(), fact.as_bytes());
        }
    }
}

/// All documents of one shard in short: their newest events with the state of their persistent ids,
/// and the clocks and quads of their graphs. Equal on all holders of the shard.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct ShardSum {
    strategy: Ulid,
    shard: u32,
    documents: u64,
    #[serde(serialize_with = "write_sum", skip_deserializing)]
    documents_sum: u128,
    quads: u64,
    #[serde(serialize_with = "write_sum", skip_deserializing)]
    graphs_sum: u128,
}

impl ShardSum {
    pub(super) fn add(shards: &mut BTreeMap<(Ulid, u32), Self>, entry: &Entry) {
        let Place::Shard(placement) = &entry.place else {
            return;
        };
        let shard = shards.entry((placement.strategy_id, placement.shard));
        let shard = shard.or_default();
        (shard.strategy, shard.shard) = (placement.strategy_id, placement.shard);
        let quads = entry.facts.get("quads");
        let quads = quads.and_then(|quads| quads.split(' ').next()?.parse::<u64>().ok());
        shard.documents += u64::from(entry.kind == "document");
        shard.quads += quads.unwrap_or_default();
        for (name, fact) in &entry.facts {
            let sum = match (entry.kind.as_str(), name.as_str()) {
                ("document" | "persistent id", NEWEST) | ("persistent id", "state") => {
                    &mut shard.documents_sum
                }
                (_, "quads" | "graph clock") => &mut shard.graphs_sum,
                _ => continue,
            };
            let name = format!("{}/{}/{name}", entry.kind, entry.id);
            *sum ^= row_hash(name.as_bytes(), fact.as_bytes());
        }
    }
}

fn write_sum<S: Serializer>(sum: &u128, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(&format_args!("{sum:032x}"))
}

/// The shards whose holders do not hold the same documents, so that each of them announces all it
/// has. A JSON file: `{"realm": "<id>", "shards": {"<strategy id>": [3, 17]}}`.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OpenShards {
    pub(super) realm: String,
    /// Empty if somebody compared and nothing differs.
    pub(super) shards: ShardSet,
}

impl OpenShards {
    /// Writes a new file and never replaces one.
    pub(super) fn write(&self, path: &Path) -> Result<(), BackupError> {
        let mut file = File::create_new(path)?;
        file.write_all(&serde_json::to_vec(self).map_err(std::io::Error::from)?)?;
        Ok(file.sync_all()?)
    }
}

/// Reads the file that [`OpenShards::write`] made for `realm`, and refuses that of another one.
pub(super) fn read_shards(path: &Path, realm: &RealmId) -> Result<OpenShards, BackupError> {
    let open: OpenShards = serde_json::from_reader(BufReader::new(File::open(path)?))
        .map_err(|error| refused(format!("{} names no shards: {error}", path.display())))?;
    if open.realm != realm.to_string() {
        return Err(refused(format!(
            "{} names the shards of realm {}, and this node is in realm {realm}",
            path.display(),
            open.realm
        )));
    }
    Ok(open)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard(shard: u32) -> PlacementRef {
        PlacementRef {
            strategy_id: Ulid::from_bytes([3; 16]),
            shard,
        }
    }

    #[test]
    fn shards_survive_file() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("shards.json");
        let realm = RealmId::from_bytes([7; 32]);
        let shards = [shard(3), shard(17)].into_iter().collect();
        let open = OpenShards {
            realm: realm.to_string(),
            shards,
        };
        open.write(&path).unwrap();
        assert_eq!(read_shards(&path, &realm).unwrap(), open);
        assert!(open.write(&path).is_err(), "no file is replaced");

        let other = read_shards(&path, &RealmId::from_bytes([8; 32])).unwrap_err();
        assert!(other.to_string().contains("this node is in realm"));
        for text in ["", "{}", r#"{"realm": "x", "shards": [], "more": 1}"#] {
            std::fs::write(&path, text).unwrap();
            let odd = read_shards(&path, &realm).unwrap_err();
            assert!(odd.to_string().contains("names no shards"), "{odd}");
        }
    }
}
