//! Moves the metadata graphs from their own database into that of the node, and compares each graph
//! before and after.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::{Fate, NewRows, OldNode, RowError, Run, decode};
use crate::merge::refused;
use crate::repair::cursor_repair::{graph_clock, graph_meta};
use aruna_core::keyspaces::{
    CRAQLE_GRAPHS_KEYSPACE, CRAQLE_LOG_KEYSPACE, CRAQLE_QUADS_KEYSPACE, CRAQLE_TERMS_KEYSPACE,
    DOCUMENT_INDEX_KEYSPACE, MATERIALIZATION_STATUS_KEYSPACE,
};
use aruna_core::metadata::{MaterializationState, MaterializationStatusRecord};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use blake3::Hasher;
use byteview::ByteView;
use commonstorage::backup::BackupError;
use commonstorage::{Database, Readable, Snapshot};
use craqle::{Dot, GraphPolicy, GraphTombstone, RejectedReplicationRecord, VectorClock};
use std::iter::Peekable;
use ulid::Ulid;

/// The row of `graphs` with the format of the store, and that of release alpha.159, which is 1.0.
const FORMAT_KEY: &[u8] = b"\0craqle-authoritative-format";
const FORMAT: &[u8] = &[0, 1, 0, 0];
const ALIAS_KEY: &[u8] = b"\0craqle-literal-aliases";
const SHACL_QUEUE_KEY: &[u8] = b"vshacl-pending-queue";
const META_PREFIX: u8 = b'M';
const CLOCK_PREFIX: u8 = b'K';
/// The row with the header of the query index.
const INDEX_HEADER: (&str, &[u8]) = ("graph/qv2_meta", b"H");
/// What the graph database knows of the files of the text index.
const SEARCH_STATE: &str = "graph/search_meta_v1";

/// Copies the keyspace `name` of the graph database. The rows of both indexes are left out, and
/// the node builds these anew. Graphs lose their old sync topic, without which they can be deleted.
pub(super) fn move_graphs(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let (old, mut notes, mut last) = (run.old, Vec::new(), None);
    run.each_row(name, |new, key, value| {
        let fate = match name {
            CRAQLE_GRAPHS_KEYSPACE => return move_state(new, (key, value), &mut notes),
            CRAQLE_QUADS_KEYSPACE if key.len() == 64 => {
                read_dots(value)?;
                let graph = key.first_chunk::<16>().copied().unwrap_or_default();
                if last.replace(graph) != Some(graph)
                    && old
                        .get(CRAQLE_GRAPHS_KEYSPACE, &state_key(META_PREFIX, &graph))?
                        .is_none()
                {
                    let graph = graph_name(old, &graph)?;
                    notes.push(format!(
                        "quads are left of the graph {graph}, which is gone"
                    ));
                }
                Fate::Kept
            }
            CRAQLE_TERMS_KEYSPACE if key.len() == 16 => {
                std::str::from_utf8(value).map_err(RowError::unreadable)?;
                Fate::Kept
            }
            CRAQLE_LOG_KEYSPACE => match (key.first(), key.len(), value.len()) {
                (Some(b'H'), 49, 8) => Fate::Kept,
                (Some(b'B'), 17.., _) => Fate::Unread,
                _ => return Err(unknown_kind()),
            },
            // By its old header the node sees that it has to build the query index anew.
            _ if (name, key) == INDEX_HEADER => Fate::Unread,
            _ if name.starts_with("graph/qv") => Fate::Dropped,
            SEARCH_STATE | "graph/search_queue_v1" => Fate::Dropped,
            "graph/mutation_receipts_v1"
            | "graph/mutation_receipt_order_v1"
            | "graph/repair_audits_v1"
            | "graph/repair_backups_v1" => Fate::Unread,
            _ => return Err(unknown_kind()),
        };
        if fate != Fate::Dropped {
            new.write(name, key, value)?;
        }
        Ok(fate)
    })?;
    run.notes.extend(notes);
    if name == SEARCH_STATE && run.old.holds_rows(name)? {
        // These rows name the files by an id, and only a node can tell whether it still reads them.
        let note = "the text index stays in the old folder. The node builds it anew after its \
                    start, and until then a search misses results";
        run.notes.push(note.to_string());
    }
    if name == CRAQLE_GRAPHS_KEYSPACE {
        if run.old.holds_rows(name)? && run.old.get(name, FORMAT_KEY)?.is_none() {
            let problem = "the graph database does not say which format it has";
            run.problems.push(problem.to_string());
        }
        match_documents(run)?;
    }
    Ok(())
}

/// Compares policy, clock and quads of every graph in the old node and in the `new` one, and tells
/// how many there are.
pub(super) fn compare_graphs(old: &OldNode, new: &Database) -> Result<String, BackupError> {
    let snapshot = new.snapshot();
    let mut before = GraphReader::new(&Source::Old(old))?;
    let mut after = GraphReader::new(&Source::New(new, &snapshot))?;
    let (mut graphs, mut quads, mut hasher) = (0, 0, Hasher::new());
    loop {
        match (before.next_graph()?, after.next_graph()?) {
            (None, None) => break,
            (Some(before), Some(after)) if before == after => {
                graphs += 1;
                quads += before.quads;
                before.add_to(&mut hasher)?;
            }
            (before, after) => {
                let id = before.or(after).map(|graph| graph.id).unwrap_or_default();
                let graph = graph_name(old, &id)?;
                return Err(refused(format!(
                    "the graph {graph} differs from the old one; nothing was published"
                )));
            }
        }
    }
    let hash = hasher.finalize();
    Ok(format!(
        "{graphs} graphs with {quads} quads have the same policy, clock and quads as before, with \
         the checksum {hash}"
    ))
}

/// Moves a row of the keyspace with the state of all graphs.
fn move_state(
    new: &mut NewRows,
    (key, value): (&[u8], &[u8]),
    notes: &mut Vec<String>,
) -> Result<Fate, RowError> {
    let fate = match (key.first(), key.len()) {
        _ if key == FORMAT_KEY => match value == FORMAT {
            true => Fate::Kept,
            false => {
                return Err(RowError::unreadable(
                    "the graph database is not of format 1.0",
                ));
            }
        },
        _ if key == ALIAS_KEY || key == SHACL_QUEUE_KEY => Fate::Unread,
        (Some(&META_PREFIX), 17) => {
            let mut meta = graph_meta(value).map_err(RowError::unreadable)?;
            if meta.irokle_topic.take().is_some() {
                new.write(CRAQLE_GRAPHS_KEYSPACE, key, &postcard::to_allocvec(&meta)?)?;
                return Ok(Fate::Rewritten);
            }
            Fate::Kept
        }
        (Some(&CLOCK_PREFIX), 17) => decode::<VectorClock>(value).map(|_| Fate::Kept)?,
        (Some(b'Z'), 17) => decode::<GraphTombstone>(value).map(|_| Fate::Kept)?,
        (Some(b'Y'), 17) => decode::<GraphPolicy>(value).map(|_| Fate::Kept)?,
        // Diagnostics, work of the text index, rules and their queue, and repaired cursors.
        (Some(b'O' | b'R' | b'X' | b'V'), 17)
        | (Some(b'D' | b'S' | b's'), 33)
        | (Some(b'A'), 97) => Fate::Unread,
        // The cursor and the graph of a sync topic, which ends with the old history.
        (Some(b'C' | b'T'), 33) => Fate::Dropped,
        (Some(b'J'), 65) => {
            let record: RejectedReplicationRecord = decode(value)?;
            notes.push(format!(
                "this node refused change {} of the graph {}, which {} made: {}",
                record.sequence,
                record
                    .graph
                    .map_or("without a name".to_string(), |graph| graph.to_string()),
                record.actor,
                record.reason
            ));
            Fate::Dropped
        }
        _ => return Err(unknown_kind()),
    };
    if fate != Fate::Dropped {
        new.write(CRAQLE_GRAPHS_KEYSPACE, key, value)?;
    }
    Ok(fate)
}

/// Names the graphs without a document and the documents without a graph.
fn match_documents(run: &mut Run<'_>) -> Result<(), BackupError> {
    let old = run.old;
    for row in old.rows(CRAQLE_GRAPHS_KEYSPACE)? {
        let (key, _) = row?;
        let Some(id) = graph_of(META_PREFIX, &key) else {
            continue;
        };
        let graph = graph_name(old, &id)?;
        let document = MetadataRegistryRecord::graph_document(&graph);
        let document =
            document.map(|document| old.get(DOCUMENT_INDEX_KEYSPACE, &document.to_bytes()));
        if document.transpose()?.flatten().is_none() {
            let note = format!("the graph {graph} belongs to no document, and is taken along");
            run.notes.push(note);
        }
    }
    let mut waiting = 0;
    for row in old.rows(DOCUMENT_INDEX_KEYSPACE)? {
        let (key, _) = row?;
        let document = <[u8; 16]>::try_from(&key[..]).map(Ulid::from_bytes);
        let document =
            document.map_err(|_| refused("a document has no readable id".to_string()))?;
        if has_graph(old, document)? {
            continue;
        }
        let status = old.get(MATERIALIZATION_STATUS_KEYSPACE, &key)?;
        let status = status.map(|row| decode::<MaterializationStatusRecord>(&row));
        match status
            .transpose()
            .map_err(|error| refused(error.to_string()))?
        {
            Some(status) if status.state == MaterializationState::Pending => waiting += 1,
            _ => run
                .notes
                .push(format!("the document {document} has no graph")),
        }
    }
    if waiting > 0 {
        run.notes.push(format!(
            "documents that wait for their graph, which the node builds after its start: {waiting}"
        ));
    }
    Ok(())
}

pub(super) fn has_graph(old: &OldNode, document: Ulid) -> Result<bool, BackupError> {
    let id = graph_id(&MetadataRegistryRecord::graph_iri_for(document));
    let meta = old.get(CRAQLE_GRAPHS_KEYSPACE, &state_key(META_PREFIX, &id))?;
    Ok(meta.is_some())
}

/// What a graph holds. Two are equal if they show the same to everybody.
#[derive(Debug, PartialEq)]
struct GraphSum {
    id: [u8; 16],
    /// Quads without this state belong to no graph.
    state: Option<(GraphPolicy, VectorClock)>,
    quads: u64,
    hash: [u8; 32],
}

impl GraphSum {
    fn add_to(&self, hasher: &mut Hasher) -> Result<(), BackupError> {
        hasher.update(&self.id);
        let state = postcard::to_allocvec(&self.state).map_err(std::io::Error::other)?;
        hasher.update(&state);
        hasher.update(&self.hash);
        Ok(())
    }
}

/// Where graphs of format 1.0 are read.
enum Source<'a> {
    Old(&'a OldNode),
    New(&'a Database, &'a Snapshot),
}

type Rows<'a> = Box<dyn Iterator<Item = Result<(ByteView, ByteView), BackupError>> + 'a>;

impl<'a> Source<'a> {
    /// The rows of the keyspace `name` in the order of their keys.
    fn rows(&self, name: &'static str) -> Result<Rows<'a>, BackupError> {
        Ok(match *self {
            Self::Old(old) => Box::new(old.rows(name)?),
            Self::New(new, snapshot) => {
                let rows = new
                    .existing_keyspace(name)?
                    .map(|rows| snapshot.iter(&rows));
                Box::new(rows.into_iter().flatten().map(|row| Ok(row.into_inner()?)))
            }
        })
    }
}

/// Reads one graph after the other in the order of their ids, and keeps only that one in memory.
struct GraphReader<'a> {
    metas: Peekable<Rows<'a>>,
    clocks: Peekable<Rows<'a>>,
    quads: Peekable<Rows<'a>>,
}

impl<'a> GraphReader<'a> {
    fn new(source: &Source<'a>) -> Result<Self, BackupError> {
        let states = |prefix: u8| -> Result<Peekable<Rows<'a>>, BackupError> {
            let rows = source.rows(CRAQLE_GRAPHS_KEYSPACE)?;
            let is_state = move |row: &Result<(ByteView, ByteView), _>| {
                row.as_ref()
                    .map_or(true, |(key, _)| graph_of(prefix, key).is_some())
            };
            Ok((Box::new(rows.filter(is_state)) as Rows<'a>).peekable())
        };
        Ok(Self {
            metas: states(META_PREFIX)?,
            clocks: states(CLOCK_PREFIX)?,
            quads: source.rows(CRAQLE_QUADS_KEYSPACE)?.peekable(),
        })
    }

    fn next_graph(&mut self) -> Result<Option<GraphSum>, BackupError> {
        let meta = next_key(&mut self.metas)?.and_then(|key| graph_of(META_PREFIX, &key));
        let quad = next_key(&mut self.quads)?;
        let quad = quad.and_then(|key| key.first_chunk::<16>().copied());
        let Some(id) = meta.into_iter().chain(quad).min() else {
            return Ok(None);
        };
        let unreadable = |error: crate::explorer::ExplorerError| refused(error.to_string());
        let clock = take_at(&mut self.clocks, &state_key(CLOCK_PREFIX, &id))?;
        let state = match take_at(&mut self.metas, &state_key(META_PREFIX, &id))? {
            Some((_, meta)) => {
                let meta = graph_meta(&meta).map_err(unreadable)?;
                // Craqle reads the clock of the metadata until a change writes one of its own.
                let clock = clock.map(|(_, clock)| graph_clock(&clock).map_err(unreadable));
                Some((meta.policy, clock.transpose()?.unwrap_or(meta.clock)))
            }
            None => None,
        };
        let (mut quads, mut hasher) = (0, Hasher::new());
        while let Some((key, dots)) = take_at(&mut self.quads, &id)? {
            // A quad without dots was removed.
            if dots.len() > 1 {
                quads += 1;
                hasher.update(&key[16..]);
                hasher.update(&(dots.len() as u64).to_be_bytes());
                hasher.update(&dots);
            }
        }
        Ok(Some(GraphSum {
            id,
            state,
            quads,
            hash: *hasher.finalize().as_bytes(),
        }))
    }
}

/// The key of the next row.
fn next_key(rows: &mut Peekable<Rows<'_>>) -> Result<Option<ByteView>, BackupError> {
    match rows.next_if(Result::is_err) {
        Some(Err(error)) => Err(error),
        _ => Ok(rows
            .peek()
            .and_then(|row| row.as_ref().ok())
            .map(|(key, _)| key.clone())),
    }
}

/// The next row whose key begins with `prefix`, after those before it.
fn take_at(
    rows: &mut Peekable<Rows<'_>>,
    prefix: &[u8],
) -> Result<Option<(ByteView, ByteView)>, BackupError> {
    while let Some(key) = next_key(rows)? {
        if key.starts_with(prefix) {
            return rows.next().transpose();
        }
        if *key > *prefix {
            break;
        }
        rows.next();
    }
    Ok(None)
}

/// The graph whose state a row with this `key` and `prefix` holds.
fn graph_of(prefix: u8, key: &[u8]) -> Option<[u8; 16]> {
    key.strip_prefix(&[prefix])?.try_into().ok()
}

fn state_key(prefix: u8, id: &[u8; 16]) -> [u8; 17] {
    let mut key = [prefix; 17];
    key[1..].copy_from_slice(id);
    key
}

/// Craqle's id of the graph `iri`, which is the hash of its name.
fn graph_id(iri: &str) -> [u8; 16] {
    let mut hasher = Hasher::new();
    hasher.update(b"craqle-term/v1\0");
    hasher.update(format!("<{iri}>").as_bytes());
    let mut id = [0; 16];
    id.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    id
}

/// The name of a graph, or its id if the terms do not hold it.
fn graph_name(old: &OldNode, id: &[u8; 16]) -> Result<String, BackupError> {
    let term = old.get(CRAQLE_TERMS_KEYSPACE, id)?;
    let name = term
        .as_deref()
        .and_then(|term| std::str::from_utf8(term).ok());
    let name = name.and_then(|term| term.strip_prefix('<')?.strip_suffix('>'));
    Ok(name.map_or_else(|| hex::encode(id), str::to_string))
}

/// Checks the dots of a quad in either of the two forms Craqle wrote.
fn read_dots(value: &[u8]) -> Result<(), RowError> {
    match value.split_first() {
        Some((b'D', dots)) if dots.len().is_multiple_of(40) => Ok(()),
        _ => decode::<Vec<Dot>>(value).map(drop),
    }
}

fn unknown_kind() -> RowError {
    RowError::unreadable("this command does not know this kind of row")
}

#[cfg(test)]
#[path = "graphs_tests.rs"]
mod tests;
