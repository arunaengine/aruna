//! Compares the files that `check` wrote: those of the nodes of one realm with each other, and that
//! of a node with the one from before its migration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::check::{
    CHANGED_KEYSPACE, NO_DEFINITION, NO_FACTS, NO_FILE, NO_FOLDER, NOT_READY, OPEN_CHANGES,
    OTHER_ROWS, row_hash,
};
use crate::error::CliError;
use crate::migrate::refused;
use aruna_core::id::NodeId;
use aruna_core::placement::cover::ShardSet;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use commonstorage::backup::BackupError;
use serde::{Deserialize, Serialize, Serializer};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Display, Formatter};
use std::fs::File;
use std::io::{BufRead, BufReader, Lines, Write};
use std::path::{Path, PathBuf};
use ulid::Ulid;

/// The facts that tell who can announce an entry.
pub(super) const NEWEST: &str = "newest event";
pub(super) const AUTHOR: &str = "author";
/// The state in a checkpoint, with the id of its event. No old node has one for an edit from before
/// release 3.0.0-alpha.134.
pub(super) const GRAPH_STATE: &str = "graph state of ";
/// The policy that `decide` adds where the compute page is hidden.
pub(super) const RUNS: &str = "runs that stay on";
/// Begins the name of the mark that a replaced save of a vault leaves, before the name of the save.
pub(super) const REPLACED: &str = "replaced ";
/// The time up to which a node has cleared revocations away.
pub(super) const FLOOR: &str = "revocation floor";
/// The kinds that the realm settles as a whole, so that no holder announces them.
const SETTLED: [&str; 2] = ["group", "user"];
/// All kinds that the realm decides over.
const DECIDED: [&str; 7] = [
    "distributed bucket",
    "group",
    "realm rights",
    "realm settings",
    "revoked token",
    "user",
    "vault",
];

/// What a YES does not promise.
const ONLY_COUNTED: &str = "Only counted, so that a change of their content stays unseen: \
                            announcements and other rows of the document sync, the states and \
                            conflicts behind rights, users and settings, notifications, summaries \
                            of objects of several parts, unfinished key renewals, storages of \
                            groups, source folders, the queue of waiting jobs, links, sizes, \
                            checkpoint marks and text jobs of documents, and terms and logs of \
                            graphs. After the decision not even the number of marks of replaced \
                            saves of vaults is compared. Files of stored copies count by their \
                            size alone, unless `check` ran with --hash-files. The facts of other \
                            nodes are not taken over, each node announces its own";

/// What the operator has to do before the migration if the nodes still move shards.
pub(super) const SETTLE_PLACEMENT: &str = "Keep all nodes of the old release running until GET \
                                /api/v1/system/realm/placement answers `transitions.active` 0 on \
                                each management node. Then add no node and no placement strategy \
                                before the stop. A move whose old node is gone never ends";

/// One `compare` invocation.
#[derive(Clone, Debug)]
pub struct CompareRequest {
    pub files: Vec<PathBuf>,
    /// The new file for the shards whose holders differ.
    pub shards: Option<PathBuf>,
    /// The code of the list of datasets that end, once somebody has agreed to it.
    pub confirm: Option<String>,
}

pub async fn compare_nodes(request: CompareRequest) -> Result<(), CliError> {
    let compare = move || -> Result<Comparison, BackupError> {
        if let Some(shards) = &request.shards
            && shards.try_exists()?
        {
            let shards = shards.display();
            return Err(refused(format!("{shards} exists already; name a new file")));
        }
        let comparison = Comparison::read(&request.files)?;
        if let Some(shards) = &request.shards {
            comparison.confirm_ended(request.confirm.as_deref())?;
            comparison.open_shards()?.write(shards)?;
        }
        Ok(comparison)
    };
    let comparison = tokio::task::spawn_blocking(compare).await??;
    print!("{comparison}");
    match comparison.differences.len() {
        0 if comparison.is_partial => Err(CliError::NotCompared),
        0 => Ok(()),
        found => Err(refused(format!("the answer is no, with {found} differences")).into()),
    }
}

/// What the files have in common and what not, in words.
pub(super) struct Comparison {
    nodes: Vec<Node>,
    /// What must not be.
    pub(super) differences: Vec<String>,
    /// What the migration or the settings of the realm explain.
    pub(super) expected: Vec<String>,
    /// What the operator has to know, though it changes no answer.
    pub(super) notes: Vec<String>,
    /// How many entries of each kind only one node has by design.
    single: BTreeMap<String, u64>,
    /// How many differences each kind has.
    kinds: BTreeMap<String, u64>,
    /// Whether rows, nodes or whole folders were not compared.
    is_partial: bool,
    /// Whether the nodes still move shards, which they have to finish before the migration.
    is_moving: bool,
    open: ShardSet,
    /// The datasets that a deletion of one node ends on the others, which still have them.
    ended: Vec<String>,
}

/// One file as the comparison names it.
struct Node {
    name: String,
    line: NodeLine,
}

impl Comparison {
    pub(super) fn read(files: &[PathBuf]) -> Result<Self, BackupError> {
        let mut files: Vec<NodeFile> =
            (files.iter().map(|path| NodeFile::open(path))).collect::<Result<_, _>>()?;
        let mut comparison = Self::new(&files)?;
        // The files have the same order, so one entry of each is enough.
        while let Some(name) = files.iter().filter_map(NodeFile::name).min() {
            let entries: Vec<_> =
                (files.iter_mut().map(|file| file.take(&name))).collect::<Result<_, _>>()?;
            comparison.add(&name, &entries);
        }
        for number in 0..files.len() {
            comparison.add_findings(number, &files);
        }
        Ok(comparison)
    }

    /// Refuses files that say nothing about each other.
    fn new(files: &[NodeFile]) -> Result<Self, BackupError> {
        let [first, _, ..] = files else {
            return Err(refused("name at least two files to compare".to_string()));
        };
        for (number, file) in files.iter().enumerate() {
            if file.line.realm != first.line.realm {
                return Err(refused(format!(
                    "{} and {} are of two realms",
                    first.name, file.name
                )));
            }
            if file.line.untouched != first.line.untouched {
                return Err(refused(format!(
                    "the first step of the migration ran only on one of {} and {}, and it changes \
                     rows. Compare files from before it with each other",
                    first.name, file.name
                )));
            }
            let is_same = |other: &&NodeFile| {
                (&other.line.node, other.line.form) == (&file.line.node, file.line.form)
            };
            if let Some(other) = files[..number].iter().find(is_same) {
                return Err(refused(format!(
                    "{} and {} are of the same node at the same time",
                    other.name, file.name
                )));
            }
        }
        // A holder leaves a document to its author. If nodes disagree about the holders of a shard,
        // the author may turn out to be none, so all of them announce it.
        let mut open = ShardSet::default();
        for (id, held) in files.iter().flat_map(|file| &file.line.holders) {
            let differs = |shard: &PlacementRef| {
                files.iter().any(|file| {
                    let known = file.line.holders.get(id);
                    known.is_none_or(|known| !known.contains(shard))
                })
            };
            open.merge(held.iter().filter(differs).collect());
        }
        let nodes = files.iter().map(|file| Node {
            name: file.name.clone(),
            line: file.line.clone(),
        });
        let mut comparison = Self {
            nodes: nodes.collect(),
            differences: Vec::new(),
            expected: Vec::new(),
            notes: Vec::new(),
            single: BTreeMap::new(),
            kinds: BTreeMap::new(),
            is_partial: false,
            is_moving: false,
            open,
            ended: Vec::new(),
        };
        // One node before and after its migration needs no other node.
        let is_pair = matches!(files, [old, new] if old.line.node == new.line.node);
        for form in [Form::Old, Form::New] {
            let absent = comparison.absent_nodes(form);
            if !is_pair && !comparison.of_form(form).is_empty() && !absent.is_empty() {
                let absent: Vec<_> = absent.iter().map(|id| short(id)).collect();
                comparison.notes.push(format!(
                    "the realm has nodes whose files {form} are not here: {}",
                    absent.join(", ")
                ));
            }
        }
        comparison.is_partial = !comparison.notes.is_empty();
        Ok(comparison)
    }

    /// The nodes of the realm, by the settings of any node, whose files of `form` are not here.
    fn absent_nodes(&self, form: Form) -> BTreeSet<String> {
        let realm = self.nodes.iter().flat_map(|node| &node.line.realm_nodes);
        let mut absent: BTreeSet<_> = realm.cloned().collect();
        for node in self.of_form(form) {
            absent.remove(&self.nodes[node].line.node);
        }
        absent
    }

    /// Compares what each file holds of the entry `name`.
    fn add(&mut self, name: &EntryName, entries: &[Option<Entry>]) {
        let known = self.differences.len();
        let mut differed = false;
        for form in [Form::Old, Form::New] {
            let present = self.of_form(form);
            if present.len() > 1 {
                self.compare_holders(name, entries, &present);
            }
            if form == Form::Old && name.kind == "document" {
                self.find_ended(name, entries, &present);
            }
            differed |= form == Form::Old && self.differences.len() > known;
        }
        for new in self.of_form(Form::New) {
            if let Some(old) = self.before(new) {
                self.compare_times(name, entries, (old, new), differed);
            }
        }
    }

    /// Compares an entry of one node before and after its migration. `differed` tells whether the
    /// nodes held it differently before.
    fn compare_times(
        &mut self,
        name: &EntryName,
        entries: &[Option<Entry>],
        (old, new): (usize, usize),
        differed: bool,
    ) {
        let node = self.nodes[new].name.clone();
        let found = (&entries[old], &entries[new]);
        if name.kind == CHANGED_KEYSPACE {
            let rows = |entry: &Option<Entry>| {
                let rows = entry.as_ref().and_then(|entry| entry.own.get("rows"));
                rows.cloned().unwrap_or_else(|| "0".to_string())
            };
            let (before, after) = (rows(found.0), rows(found.1));
            if before != after {
                self.expected.push(format!(
                    "{}: {before} rows before and {after} on {node}, as this release keeps them \
                     in another form or not at all",
                    name.id
                ));
            }
            return;
        }
        let has_decided = !self.nodes[new].line.waits && DECIDED.contains(&name.kind.as_str());
        // The realm decides over what its nodes held differently, and `decide` names it. Of a vault
        // only replaced saves go, and each of them leaves its mark.
        let is_decided = has_decided && differed && name.kind != "vault";
        let others = self.of_form(Form::Old);
        let mut others = others.into_iter().map(|other| &entries[other]);
        // Facts that the migration or the decision adds, unless an old node had them already.
        let is_added = |fact: &str| {
            let is_ours = fact.starts_with(GRAPH_STATE) || has_decided && fact == RUNS;
            let has = |old: &Entry| old.facts.contains_key(fact) || old.own.contains_key(fact);
            is_ours && !others.clone().flatten().any(has)
        };
        let after = entries[new].clone().map(|mut entry| {
            entry.facts.retain(|fact, _| !is_added(fact));
            entry.own.retain(|fact, _| !is_added(fact));
            entry
        });
        // A node that lacked something gets it from another one.
        let is_known = after.as_ref().is_some_and(|new| {
            let mut others = others.clone().flatten();
            others.any(|other| other.facts == new.facts) && !new.facts.is_empty()
        });
        // The decided placement may leave an entry to other nodes, which have it.
        let present = self.of_form(Form::New);
        let holds = |node, shard| self.is_holder(node, &present, shard);
        let is_settled = SETTLED.contains(&name.kind.as_str());
        let has_left = is_settled
            && present.iter().any(|holder| {
                match entries[*holder].as_ref().map(|entry| &entry.place) {
                    Some(Place::Shard(shard)) => holds(*holder, shard) && !holds(new, shard),
                    _ => false,
                }
            });
        match (&entries[old], &after) {
            (Some(_), None)
                if has_decided && has_left || is_decided && others.any(Option::is_none) =>
            {
                let text = format!("{name}: gone on {node} by the decision of the realm");
                self.expected.push(text);
            }
            (Some(_), None) => self.differ(name, format!("is gone on {node}")),
            (None, Some(_)) if is_known || is_decided => {
                let text = format!("{name}: new on {node}, which lacked what another node had");
                self.expected.push(text);
            }
            (None, Some(_)) => self.differ(name, format!("is new on {node} and in no old file")),
            (Some(old), Some(new)) => {
                let names = ["before".to_string(), "after".to_string()];
                let mut facts = old.facts.clone();
                let is_marked = |fact: &str| new.own.contains_key(&format!("{REPLACED}{fact}"));
                facts.retain(|fact, _| !has_decided || !is_marked(fact));
                let mut changes = tell_facts(&names, &[&facts, &new.facts]);
                if is_decided && !changes.is_empty() || facts.len() < old.facts.len() {
                    let text = format!("{name}: changed on {node} by the decision of the realm");
                    self.expected.push(text);
                }
                if is_decided {
                    changes.clear();
                }
                // The decision marks replaced saves and moves the floor, but never back.
                let floor = |entry: &Entry| entry.own.get(FLOOR)?.parse::<u64>().ok();
                if !has_decided || floor(new) < floor(old) {
                    changes.extend(tell_facts(&names, &[&old.own, &new.own]));
                }
                if !changes.is_empty() {
                    self.differ(name, format!("changed on {node}: {}", changes.join("; ")));
                }
            }
            (None, None) => {}
        }
    }

    /// Compares an entry on all nodes of `present` that have to hold it.
    fn compare_holders(&mut self, name: &EntryName, entries: &[Option<Entry>], present: &[usize]) {
        let Some(first) = present.iter().find_map(|node| entries[*node].as_ref()) else {
            return;
        };
        let has_place = |node: &&usize| match &first.place {
            Place::Everywhere => true,
            Place::Shard(placement) => self.is_holder(**node, present, placement),
            Place::Node => false,
        };
        let holders: Vec<usize> = present.iter().filter(has_place).copied().collect();
        if first.place == Place::Node {
            let number = present.iter().filter(|node| entries[**node].is_some());
            *self.single.entry(name.kind.clone()).or_default() += number.count() as u64;
            return;
        }
        let names = |nodes: &[usize]| {
            let names = nodes.iter().map(|node| self.nodes[*node].name.clone());
            names.collect::<Vec<_>>()
        };
        let (there, missing): (Vec<usize>, Vec<usize>) =
            holders.iter().partition(|node| entries[**node].is_some());
        let mut faults = Vec::new();
        if !missing.is_empty() {
            let other = present.iter().filter(|node| entries[**node].is_some());
            let other: Vec<usize> = other.copied().collect();
            faults.push(format!(
                "missing on {}, there on {}",
                joined(&names(&missing)),
                joined(&names(&other))
            ));
        }
        let facts: Vec<_> = (there.iter())
            .filter_map(|node| entries[*node].as_ref().map(|entry| &entry.facts))
            .collect();
        faults.extend(tell_facts(&names(&there), &facts));
        if name.kind == "realm settings" && faults.iter().any(|fault| fault.contains("placement")) {
            self.is_moving = true;
        }
        if let Place::Shard(placement) = first.place
            && !SETTLED.contains(&name.kind.as_str())
        {
            if !faults.is_empty() {
                self.open.insert(placement);
            }
            faults.extend(self.silent_holders(entries, present, &placement));
        }
        faults.extend(self.silent_author(entries, present));
        if !faults.is_empty() {
            self.differ(name, faults.join("; "));
        }
    }

    /// Notes a dataset that one node deleted while another still has it. An old deletion does not name
    /// what its author had seen, so after the migration it is final on all nodes.
    fn find_ended(&mut self, name: &EntryName, entries: &[Option<Entry>], present: &[usize]) {
        let with = |fact: &str, without: &str| {
            let has = |node: &&usize| {
                let entry = entries[**node].as_ref();
                let has = |fact| {
                    entry.is_some_and(|entry| {
                        entry.facts.contains_key(fact) || entry.own.contains_key(fact)
                    })
                };
                has(fact) && !has(without)
            };
            let nodes = present.iter().filter(has);
            let names = nodes.map(|node| self.nodes[*node].name.clone());
            names.collect::<Vec<_>>()
        };
        let (deleted, there) = (with("delete", "record"), with("record", "delete"));
        if !deleted.is_empty() && !there.is_empty() {
            let (deleted, there) = (joined(&deleted), joined(&there));
            let id = &name.id;
            (self.ended).push(format!(
                "dataset {id}: deleted on {deleted}, there on {there}"
            ));
        }
    }

    /// Refuses until somebody has agreed to the datasets that end, which the code stands for.
    fn confirm_ended(&self, confirm: Option<&str>) -> Result<(), BackupError> {
        let list = self.ended.join("\n- ");
        let code = blake3::hash(list.as_bytes()).to_hex()[..8].to_string();
        if self.ended.is_empty() || confirm == Some(&*code) {
            return Ok(());
        }
        Err(refused(format!(
            "no list of shards was written, since somebody has to agree first that these datasets \
             end on all nodes:\n- {list}\nIf that is right, run this command again with `--confirm \
             {code}`. To keep one, save its RO-Crate from a node that still has it first, and create \
             it anew after the migration"
        )))
    }

    /// Whether `node` has to hold the shard by the settings of any node of `present`, since their
    /// settings may differ.
    fn is_holder(&self, node: usize, present: &[usize], placement: &PlacementRef) -> bool {
        let id = &self.nodes[node].line.node;
        (present.iter()).any(|teller| {
            let held = self.nodes[*teller].line.holders.get(id);
            held.is_some_and(|held| held.contains(placement))
        })
    }

    /// Only a holder can announce an entry. Tells by whose settings no holder has it. A holder whose
    /// file is not here may have it.
    fn silent_holders(
        &self,
        entries: &[Option<Entry>],
        present: &[usize],
        placement: &PlacementRef,
    ) -> Option<String> {
        let lacks = |id: &String| {
            let mut nodes = present.iter();
            let node = nodes.find(|node| self.nodes[**node].line.node == *id);
            node.is_some_and(|node| entries[*node].is_none())
        };
        let tellers = present.iter().map(|teller| &self.nodes[*teller]);
        let tellers = tellers.filter(|teller| {
            let holders = teller.line.holders.iter();
            let mut holders = holders.filter(|(_, held)| held.contains(placement));
            holders.all(|(id, _)| lacks(id))
        });
        let tellers: Vec<_> = tellers.map(|teller| teller.name.clone()).collect();
        (!tellers.is_empty()).then(|| {
            format!(
                "nobody can announce it, as no holder of its shard has it by the settings of {}. A \
                 current holder needs a copy of it while the old release still runs",
                joined(&tellers)
            )
        })
    }

    /// Some entries count only from the node that wrote them. Tells if that one lacks the newest
    /// event, since then nobody can announce it.
    fn silent_author(&self, entries: &[Option<Entry>], present: &[usize]) -> Option<String> {
        let event = |node: usize| entries[node].as_ref()?.facts.get(NEWEST);
        let newest = (present.iter().copied()).max_by_key(|node| event(*node))?;
        let author = entries[newest].as_ref()?.facts.get(AUTHOR)?;
        let at = (present.iter()).find(|node| self.nodes[**node].line.node == *author);
        let reason = match at {
            Some(at) if event(*at) == event(newest) => return None,
            Some(at) => format!("its author {} lacks it", self.nodes[*at].name),
            None if self.nodes[newest].line.realm_nodes.contains(author) => return None,
            None => format!("its author {} is no node of the realm", short(author)),
        };
        let event = event(newest)?;
        Some(format!(
            "nobody can announce its newest event {event}, since {reason}"
        ))
    }

    /// Adds what `check` found on one node, unless the node was so before its migration.
    fn add_findings(&mut self, number: usize, files: &[NodeFile]) {
        let node = &self.nodes[number];
        let is_before = |other: &Node| other.line.node == node.line.node;
        if node.line.form == Form::Old
            && self.nodes.iter().filter(|other| is_before(other)).count() > 1
        {
            return;
        }
        let before = self.before(number).map(|old| &files[old].findings);
        for finding in &files[number].findings {
            let known = before.and_then(|before| {
                let mut same = before.iter();
                same.find(|old| (&old.what, &old.at) == (&finding.what, &finding.at))
            });
            let mut text = format!("{}, {finding}", node.name);
            // The same cases, and none of them worse than before.
            let is_known =
                known.is_some_and(|old| (old.weight, old.cases) == (finding.weight, finding.cases));
            if is_known {
                text.push_str(". It was so before the migration");
            } else if [NO_FILE, NO_FOLDER].contains(&finding.what.as_str()) {
                text.push_str(". If the files lie elsewhere, run `check` with --files-at");
            }
            // A backup holds no files, but a folder that was there before is lost.
            let is_lost = finding.what == NO_FOLDER && before.is_some();
            if (finding.weight == Weight::Lost || is_lost) && !is_known {
                self.is_moving |= finding.what == OPEN_CHANGES;
                self.differences.push(text);
                *self.kinds.entry("gap".to_string()).or_default() += 1;
            } else {
                // The files of a remote storage are never read, so they are only named.
                self.is_partial |= [OTHER_ROWS, NO_FOLDER].contains(&finding.what.as_str());
                self.notes.push(text);
            }
        }
    }

    fn differ(&mut self, name: &EntryName, text: String) {
        self.differences.push(format!("{name}: {text}"));
        *self.kinds.entry(name.kind.clone()).or_default() += 1;
    }

    fn of_form(&self, form: Form) -> Vec<usize> {
        let nodes = self.nodes.iter().enumerate();
        let nodes = nodes.filter(|(_, node)| node.line.form == form);
        nodes.map(|(number, _)| number).collect()
    }

    /// The file of the same node from before its migration.
    fn before(&self, new: usize) -> Option<usize> {
        let new = &self.nodes[new].line;
        let is_old = |old: &Node| old.line.form == Form::Old && new.form == Form::New;
        (self.nodes.iter()).position(|old| is_old(old) && old.line.node == new.node)
    }

    /// The shards whose holders differ, which only the files of all nodes together tell. Files from
    /// before the migration and from after it are not compared with each other.
    pub(super) fn open_shards(&self) -> Result<OpenShards, BackupError> {
        let realm = self.nodes.iter().flat_map(|node| &node.line.realm_nodes);
        let realm: BTreeSet<_> = realm.cloned().collect();
        let missing = [Form::Old, Form::New].map(|form| self.absent_nodes(form));
        let missing = missing.iter().min_by_key(|missing| missing.len());
        if let Some(missing) = missing.filter(|missing| !missing.is_empty()) {
            let missing: Vec<_> = missing.iter().map(|id| short(id)).collect();
            return Err(refused(format!(
                "no list of shards was written, since it needs the files of all nodes of the realm. \
                 Missing: {}",
                missing.join(", ")
            )));
        }
        Ok(OpenShards {
            realm: self.nodes[0].line.realm.clone(),
            nodes: realm.into_iter().collect(),
            shards: self.open.clone(),
        })
    }
}

impl Display for Comparison {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        writeln!(f, "Compared, realm {}:", self.nodes[0].line.realm)?;
        for Node { name, line } in &self.nodes {
            let step = if line.untouched {
                " and its first step"
            } else {
                ""
            };
            writeln!(
                f,
                "- {name}: node {}, {}{step}",
                short(&line.node),
                line.form
            )?;
        }
        let single = self.single.iter();
        let single: Vec<_> = single
            .map(|(kind, number)| format!("{kind} {number}"))
            .collect();
        let single = (!single.is_empty()).then(|| {
            let single = single.join(", ");
            format!("each belongs to one node and was not compared with the others: {single}")
        });
        let expected: Vec<_> = self.expected.iter().chain(&single).collect();
        let parts = [
            ("Expected:", expected),
            ("To know:", self.notes.iter().collect()),
            ("Ends on all nodes:", self.ended.iter().collect()),
            ("Differences:", self.differences.iter().collect()),
        ];
        for (title, texts) in parts {
            if !texts.is_empty() {
                writeln!(f, "\n{title}")?;
            }
            for text in texts {
                writeln!(f, "- {text}")?;
            }
        }
        if self.is_moving {
            writeln!(f, "\nTo do before the migration:\n- {SETTLE_PLACEMENT}")?;
        }
        writeln!(f, "\n{ONLY_COUNTED}.")?;
        let kinds = self.kinds.iter();
        let kinds: Vec<_> = kinds
            .map(|(kind, number)| format!("{kind} {number}"))
            .collect();
        match (kinds.is_empty(), self.is_partial) {
            (false, _) => writeln!(f, "\nNO: something differs ({}).", kinds.join(", ")),
            (true, false) => writeln!(f, "\nYES: nothing is missing, and nothing differs."),
            (true, true) => writeln!(
                f,
                "\nNOT COMPLETE: nothing differs in what was compared, but not everything was (see \
                 `To know`)."
            ),
        }
    }
}

type Facts = BTreeMap<String, String>;

/// Names the facts that differ, with the nodes or times of each value.
fn tell_facts(names: &[String], facts: &[&Facts]) -> Vec<String> {
    let mut all: Vec<_> = facts.iter().flat_map(|facts| facts.keys()).collect();
    all.sort_unstable();
    all.dedup();
    let mut texts = Vec::new();
    for fact in all {
        let mut values: Vec<(Option<&String>, Vec<String>)> = Vec::new();
        for (name, facts) in names.iter().zip(facts) {
            let value = facts.get(fact);
            match values.iter_mut().find(|(known, _)| *known == value) {
                Some((_, names)) => names.push(name.clone()),
                None => values.push((value, vec![name.clone()])),
            }
        }
        if values.len() < 2 {
            continue;
        }
        // Rows are a number and a sum, which tells nobody anything.
        let number = |value: &Option<&String>| {
            let value = value.map_or("none", |value| value.as_str());
            value.split(' ').next().unwrap_or_default().to_string()
        };
        let mut numbers: Vec<_> = values.iter().map(|(value, _)| number(value)).collect();
        numbers.sort_unstable();
        numbers.dedup();
        let told = values.iter().map(|(value, names)| match numbers.len() {
            1 => joined(names),
            _ => format!("{} {}", number(value), joined(names)),
        });
        let told: Vec<_> = told.collect();
        texts.push(match numbers.len() {
            1 => format!("another content of {fact} ({})", told.join(" against ")),
            _ => format!("{fact}: {}", told.join(", ")),
        });
    }
    texts
}

fn joined(names: &[String]) -> String {
    names.join(" and ")
}

/// The first characters of a node id, as the portal shows them.
pub(super) fn short(id: &str) -> &str {
    id.get(..8).unwrap_or(id)
}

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
    /// Whether the first step of the migration never ran on this node.
    pub(super) untouched: bool,
    /// Whether the node waits for the decision of its realm.
    pub(super) waits: bool,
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
    /// One sum over the hashes of all cases, so that another case is another sum.
    pub(super) cases: u64,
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
            OPEN_CHANGES => return write!(f, "{what} {at}: {number} {first}"),
            NOT_READY | NO_FACTS => return write!(f, "{at}, {what}"),
            NO_DEFINITION => ": ",
            _ => ", the first is ",
        };
        write!(f, "{at}, {what}: {number}{link}{first}")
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

/// The shards whose holders lack documents of each other or are not the same by each node, so that
/// every holder announces all it has. A JSON file: `{"realm": "<id>", "nodes": ["<id>"], "shards":
/// {"<strategy id>": [3, 17]}}`.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OpenShards {
    pub(super) realm: String,
    /// The nodes whose files were compared. That a file was older than its node nobody notices.
    pub(super) nodes: Vec<String>,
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

/// Reads the file that [`OpenShards::write`] made for `realm` with the file of `node`, and refuses
/// any other one.
pub(super) fn read_shards(
    path: &Path,
    (realm, node): (&RealmId, &NodeId),
) -> Result<OpenShards, BackupError> {
    let open: OpenShards = serde_json::from_reader(BufReader::new(File::open(path)?))
        .map_err(|error| refused(format!("{} names no shards: {error}", path.display())))?;
    if open.realm != realm.to_string() {
        return Err(refused(format!(
            "{} names the shards of realm {}, and this node is in realm {realm}",
            path.display(),
            open.realm
        )));
    }
    if !open.nodes.contains(&node.to_string()) {
        return Err(refused(format!(
            "{} was made without the file of this node, {node}",
            path.display()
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

    /// The first line of a node in a realm where all hold shard 1, and each of the others belongs to
    /// one or two nodes. Nobody holds shard 9.
    fn node(id: &str, form: Form) -> Line {
        let held = [("a", vec![1, 2]), ("b", vec![1, 3]), ("c", vec![1, 3, 4])];
        let holders = held.map(|(id, shards)| {
            let shards = shards.into_iter().map(shard);
            (id.to_string(), shards.collect())
        });
        Line::Node(NodeLine {
            realm: "realm".to_string(),
            node: id.to_string(),
            form,
            untouched: false,
            waits: false,
            realm_nodes: ["a", "b", "c"].map(String::from).to_vec(),
            holders: BTreeMap::from(holders),
        })
    }

    fn entry(kind: &str, id: &str, place: Place, facts: &[(&str, &str)]) -> Line {
        let facts = (facts.iter()).map(|(name, fact)| (name.to_string(), fact.to_string()));
        Line::Entry(Entry {
            kind: kind.to_string(),
            id: id.to_string(),
            place,
            facts: facts.collect(),
            own: BTreeMap::new(),
        })
    }

    struct Folder(tempfile::TempDir);

    impl Folder {
        fn new() -> Self {
            Self(tempfile::tempdir().unwrap())
        }

        fn write(&self, name: &str, lines: &[Line]) -> PathBuf {
            let path = self.0.path().join(name);
            let lines = lines
                .iter()
                .map(|line| serde_json::to_string(line).unwrap());
            std::fs::write(&path, lines.collect::<Vec<_>>().join("\n")).unwrap();
            path
        }
    }

    #[test]
    fn asks_only_holders() {
        let folder = Folder::new();
        let document = |id: &str, on: u32, event: &str| {
            entry("document", id, Place::Shard(shard(on)), &[(NEWEST, event)])
        };
        let files = [
            folder.write(
                "one",
                &[
                    node("a", Form::Old),
                    entry("bucket", "x", Place::Node, &[]),
                    document("away", 4, "5"),
                    document("both", 1, "5"),
                    document("first", 2, "5"),
                    document("lost", 1, "5"),
                    document("nobody", 9, "5"),
                    document("other", 1, "5"),
                    Line::End,
                ],
            ),
            folder.write(
                "two",
                &[
                    node("b", Form::Old),
                    document("both", 1, "5"),
                    document("other", 1, "6"),
                    Line::End,
                ],
            ),
            folder.write(
                "three",
                &[
                    node("c", Form::Old),
                    document("both", 1, "5"),
                    document("lost", 1, "5"),
                    document("other", 1, "5"),
                    Line::End,
                ],
            ),
        ];

        let found = Comparison::read(&files).unwrap();

        let expected = [
            "document away: missing on three, there on one; nobody can announce it, as no holder \
             of its shard has it by the settings of one and two and three. A current holder \
             needs a copy of it while the old release still runs",
            "document lost: missing on two, there on one and three",
            "document nobody: nobody can announce it, as no holder of its shard has it by the \
             settings of one and two and three. A current holder needs a copy of it while the \
             old release still runs",
            "document other: newest event: 5 one and three, 6 two",
        ];
        assert_eq!(found.differences, expected);
        let open = found.open_shards().unwrap().shards;
        assert_eq!(open, [shard(1), shard(4)].into_iter().collect());
        let text = found.to_string();
        assert!(text.contains("not compared with the others: bucket 1"));
        assert!(text.ends_with("NO: something differs (document 4).\n"));

        let two = Comparison::read(&files[..2]).unwrap();
        assert!(two.notes[0].ends_with("are not here: c"), "{:?}", two.notes);
        // The third node may have the document of its shard.
        assert!(!two.differences.iter().any(|text| text.contains("away")));
        let error = two.open_shards().unwrap_err().to_string();
        assert!(error.ends_with("Missing: c"), "{error}");
        // The file of the third node is there, but from after its migration.
        let late = folder.write("late", &[node("c", Form::New), Line::End]);
        let mixed = Comparison::read(&[files[0].clone(), files[1].clone(), late]).unwrap();
        let error = mixed.open_shards().unwrap_err().to_string();
        assert!(error.ends_with("Missing: c"), "{error}");
    }

    #[test]
    fn opens_disputed_shards() {
        let folder = Folder::new();
        let document = |on: u32| entry("document", "1", Place::Shard(shard(on)), &[(NEWEST, "5")]);
        let one = [node("a", Form::Old), document(1), Line::End];
        let two = [node("b", Form::Old), document(1), Line::End];
        let three = [node("c", Form::Old), document(1), Line::End];
        let open = |two: &[Line]| {
            let files = [("one", &one[..]), ("two", two), ("three", &three)];
            let files = files.map(|(name, lines)| folder.write(name, lines));
            let found = Comparison::read(&files).unwrap();
            assert_eq!(found.differences, Vec::<String>::new());
            found.open_shards().unwrap().shards
        };
        assert_eq!(open(&two), ShardSet::default());

        // By the settings of the second node shard 1 moved from `a` to `d`.
        let [Line::Node(mut other), document, end] = two else {
            panic!("the first line is a node");
        };
        let mut left = other.holders["a"].clone();
        left.remove(&[shard(1)].into_iter().collect(), &ShardSet::default());
        other.holders.insert("a".to_string(), left);
        let joined = [shard(1)].into_iter().collect();
        other.holders.insert("d".to_string(), joined);
        let expected: ShardSet = [shard(1)].into_iter().collect();
        assert_eq!(open(&[Line::Node(other), document, end]), expected);

        // Of two nodes each takes only the other one for the holder of shard 1.
        let only = |id: &str, holder: &str| {
            let Line::Node(mut line) = node(id, Form::Old) else {
                panic!("the first line is a node");
            };
            line.realm_nodes = ["a", "b"].map(String::from).to_vec();
            line.holders = BTreeMap::from([(holder.to_string(), expected.clone())]);
            let settings = [("placement activations", holder)];
            let settings = entry("realm settings", "all", Place::Everywhere, &settings);
            let document = entry("document", "1", Place::Shard(shard(1)), &[(NEWEST, "5")]);
            folder.write(id, &[Line::Node(line), document, settings, Line::End])
        };
        let found = Comparison::read(&[only("a", "b"), only("b", "a")]).unwrap();
        assert_eq!(found.open_shards().unwrap().shards, expected);
        assert!(found.to_string().contains("NO: "), "{found}");
    }

    // One node deleted a dataset that another still shows. It is named, and the list that the
    // migration needs is only written once somebody has agreed to exactly this list.
    #[test]
    fn ends_after_confirmation() {
        let folder = Folder::new();
        let dataset = |id: &str, fact: &str| {
            let facts = [(NEWEST, "5"), (fact, "1 00")];
            entry("document", id, Place::Shard(shard(1)), &facts)
        };
        let both = |fact: &str| dataset("2", fact);
        let files = [("a", "delete"), ("b", "record"), ("c", "record")].map(|(id, fact)| {
            let lines = [
                node(id, Form::Old),
                dataset("1", fact),
                both("delete"),
                Line::End,
            ];
            folder.write(id, &lines)
        });
        let found = Comparison::read(&files).unwrap();
        let ended = "dataset 1: deleted on a, there on b and c";
        assert_eq!(found.ended, [ended]);
        assert!(found.to_string().contains(ended), "{found}");
        let refusal = found.confirm_ended(None).unwrap_err().to_string();
        assert!(refusal.contains(ended), "{refusal}");
        assert!(found.confirm_ended(Some("00000000")).is_err());
        let (_, code) = refusal.split_once("--confirm ").unwrap();
        found.confirm_ended(Some(&code[..8])).unwrap();
    }

    /// The node `id`, which waits for the decision of its realm or not.
    fn waiting(id: &str, form: Form, waits: bool) -> Line {
        let Line::Node(line) = node(id, form) else {
            panic!("the first line is a node");
        };
        Line::Node(NodeLine { waits, ..line })
    }

    #[tokio::test]
    async fn names_missing_files() {
        let folder = Folder::new();
        let file = |name: &str, line: Line| folder.write(name, &[line, Line::End]);
        let old = file("old", node("a", Form::Old));
        let shown = |files: &[&PathBuf]| {
            let files: Vec<_> = files.iter().map(|file| file.to_path_buf()).collect();
            Comparison::read(&files).unwrap().to_string()
        };
        let new = file("new", node("a", Form::New));
        assert!(shown(&[&old, &new]).contains("\nYES: "));

        // Nothing here belongs together.
        let stranger = file("stranger", node("b", Form::New));
        let text = shown(&[&old, &stranger]);
        assert!(
            text.contains("before the migration are not here: b, c"),
            "{text}"
        );
        assert!(
            text.contains("after the migration are not here: a, c"),
            "{text}"
        );
        assert!(text.contains("\nNOT COMPLETE: "), "{text}");

        // Only one node of the realm was migrated yet.
        let [second, third] = ["b", "c"].map(|id| file(id, node(id, Form::Old)));
        let text = shown(&[&old, &second, &third, &new]);
        assert!(text.contains("\nNOT COMPLETE: "), "{text}");
        let request = CompareRequest {
            files: vec![old, stranger],
            shards: None,
            confirm: None,
        };
        let ended = compare_nodes(request).await;
        assert!(matches!(ended, Err(CliError::NotCompared)), "{ended:?}");

        // The first node has not heard of the third one yet.
        let Line::Node(mut late) = node("a", Form::Old) else {
            panic!("the first line is a node");
        };
        late.realm_nodes.pop();
        let late = file("late", Line::Node(late));
        let text = shown(&[&late, &file("two", node("b", Form::Old))]);
        assert!(text.contains("are not here: c"), "{text}");
        assert!(text.contains("\nNOT COMPLETE: "), "{text}");
    }

    #[test]
    fn tells_new_losses() {
        let folder = Folder::new();
        let file = |name: &str, form, (weight, what, cases): (Weight, &str, u64)| {
            let finding = Finding {
                weight,
                what: what.to_string(),
                at: "node:default".to_string(),
                number: 1,
                first: "x".to_string(),
                cases,
            };
            folder.write(name, &[node("a", form), Line::Finding(finding), Line::End])
        };
        let compared = |old, new| {
            let files = [file("old", Form::Old, old), file("new", Form::New, new)];
            let found = Comparison::read(&files).unwrap();
            (found.differences.len(), found.to_string())
        };
        let lost = (Weight::Lost, NO_FILE, 1);
        let (number, text) = compared(lost, lost);
        assert!(number == 0 && text.contains("\nYES: "), "{text}");
        // Another file is gone now, and what was a row too many is a loss now.
        assert_eq!(compared((Weight::Lost, NO_FILE, 2), lost).0, 1);
        assert_eq!(compared((Weight::Left, NO_FILE, 1), lost).0, 1);

        for (what, answer) in [
            (OTHER_ROWS, "\nNOT COMPLETE: "),
            (NO_FOLDER, "\nNOT COMPLETE: "),
            ("remote files", "\nYES: "),
        ] {
            let unchecked = (Weight::Unchecked, what, 1);
            let (_, text) = compared(unchecked, unchecked);
            assert!(text.contains(answer), "{text}");
        }
    }

    #[test]
    fn floor_only_grows() {
        let folder = Folder::new();
        let compared = |old: &str, new: &str| {
            let file = |name: &str, form, floor: &str| {
                let settings = Entry {
                    kind: "realm settings".to_string(),
                    id: "all".to_string(),
                    place: Place::Everywhere,
                    facts: BTreeMap::new(),
                    own: BTreeMap::from([("revocation floor".to_string(), floor.to_string())]),
                };
                folder.write(name, &[node("a", form), Line::Entry(settings), Line::End])
            };
            let files = [file("old", Form::Old, old), file("new", Form::New, new)];
            Comparison::read(&files).unwrap().differences
        };
        // The numbers have another order as texts.
        assert_eq!(compared("9", "10"), Vec::<String>::new());
        assert_eq!(compared("10", "9").len(), 1);
    }

    #[test]
    fn compares_graph_states() {
        let folder = Folder::new();
        let file = |name: &str, line, state: &[(&str, &str)]| {
            let facts = [&[("record", "1 aa")], state].concat();
            let document = entry("document", "1", Place::Shard(shard(3)), &facts);
            folder.write(name, &[line, document, Line::End])
        };
        let state = format!("{GRAPH_STATE}2");
        let old = file("old", node("b", Form::Old), &[]);
        let one = file("one", node("b", Form::New), &[(&state, "1 aa")]);
        let two = file("two", node("c", Form::New), &[(&state, "1 bb")]);
        let found = Comparison::read(&[old, one.clone()]).unwrap();
        assert_eq!(found.differences, Vec::<String>::new());
        let found = Comparison::read(&[one, two]).unwrap();
        let expected = ["document 1: another content of graph state of 2 (one against two)"];
        assert_eq!(found.differences, expected);
    }

    #[test]
    fn believes_any_node() {
        let folder = Folder::new();
        let document =
            |id: &str, on: u32| entry("document", id, Place::Shard(shard(on)), &[(NEWEST, "5")]);
        let settings = |epoch: &str| {
            let facts = [("placement activations", epoch)];
            entry("realm settings", "all", Place::Everywhere, &facts)
        };
        // The second node knows nothing yet of the shards that moved to it.
        let mut two = node("b", Form::Old);
        if let Line::Node(two) = &mut two {
            two.holders.remove("b");
        }
        let one = [
            node("a", Form::Old),
            document("1", 1),
            settings("1 aa"),
            Line::End,
        ];
        let two = [two, document("2", 1), settings("1 bb"), Line::End];
        let files = [folder.write("one", &one), folder.write("two", &two)];
        let found = Comparison::read(&files).unwrap();
        assert!(found.to_string().contains(SETTLE_PLACEMENT), "{found}");
        let expected = [
            "document 1: missing on two, there on one",
            "document 2: missing on one, there on two",
            "realm settings all: another content of placement activations (one against two)",
        ];
        assert_eq!(found.differences, expected);

        // By the settings of the second node only the first one could announce the document.
        let Ok(mut comparison) = Comparison::read(&files) else {
            panic!("the files are readable");
        };
        comparison.nodes[1].line.holders.remove("c");
        let entries = [None, NodeFile::open(&files[1]).unwrap().next];
        let silent = comparison.silent_holders(&entries, &[0, 1], &shard(1));
        assert!(silent.unwrap().contains("by the settings of two."));
    }

    #[test]
    fn names_silent_authors() {
        let folder = Folder::new();
        let id = |id: &str, author: &str, event: &str| {
            let facts = [(AUTHOR, author), (NEWEST, event)];
            entry("persistent id", id, Place::Shard(shard(1)), &facts)
        };
        let one = [
            node("a", Form::Old),
            id("behind", "b", "6"),
            id("fine", "a", "5"),
            id("stranger", "z", "5"),
            Line::End,
        ];
        let two = [
            node("b", Form::Old),
            id("behind", "b", "5"),
            id("fine", "a", "5"),
            id("stranger", "z", "5"),
            Line::End,
        ];
        let files = [folder.write("one", &one), folder.write("two", &two)];
        let found = Comparison::read(&files).unwrap().differences;
        assert_eq!(found.len(), 2, "{found:?}");
        assert!(found[0].contains("newest event 6, since its author two lacks it"));
        assert!(found[1].contains("its author z is no node of the realm"));
    }

    #[test]
    fn expects_other_nodes() {
        let folder = Folder::new();
        let write = |name: &str, node: Line, kind: &str, held: &[(&str, &str)]| {
            let held = held.iter();
            let held =
                held.map(|(id, record)| entry(kind, id, Place::Everywhere, &[("record", record)]));
            let lines: Vec<_> = [node].into_iter().chain(held).chain([Line::End]).collect();
            folder.write(name, &lines)
        };
        let all = [("1", "1 aa"), ("2", "1 bb")];
        let compared = |kind: &str, waits| {
            // The second node lacks an entry, has two others in another form and one alone.
            let held = [("2", "1 cc"), ("3", "1 dd"), ("4", "1 ee")];
            let first = [&all[..], &[("4", "1 ff")]].concat();
            let files = [
                write("one", node("a", Form::Old), kind, &first),
                write("two", node("b", Form::Old), kind, &held),
                write("new", waiting("b", Form::New, waits), kind, &all),
            ];
            let found = Comparison::read(&files).unwrap();
            let of_new = |texts: Vec<String>| {
                let texts = texts.into_iter().filter(|text| text.contains(" on new"));
                texts.collect::<Vec<_>>()
            };
            (of_new(found.expected), of_new(found.differences))
        };
        let new = "1: new on new, which lacked what another node had";
        // Only the realm may replace what a node held, and only among its rights and settings.
        for (kind, waits) in [("group", true), ("document", false), ("vault", false)] {
            let expected = [format!("{kind} {new}")];
            let differences = [
                "2: changed on new: another content of record (before against after)",
                "3: is gone on new",
                "4: is gone on new",
            ];
            let differences = differences.map(|text| format!("{kind} {text}"));
            assert_eq!(
                compared(kind, waits),
                (expected.to_vec(), differences.to_vec())
            );
        }
        let decided = [
            new,
            "2: changed on new by the decision of the realm",
            "3: gone on new by the decision of the realm",
        ];
        let decided = decided.map(|text| format!("group {text}"));
        // A group that every node had must not go.
        let lost = vec!["group 4: is gone on new".to_string()];
        assert_eq!(compared("group", false), (decided.to_vec(), lost));

        // Without the first node nobody can explain the change.
        let files = [
            write("two", node("b", Form::Old), "group", &[("2", "1 cc")]),
            write("new", node("b", Form::New), "group", &all),
        ];
        let expected = [
            "group 1: is new on new and in no old file",
            "group 2: changed on new: another content of record (before against after)",
        ];
        assert_eq!(Comparison::read(&files).unwrap().differences, expected);
    }

    #[test]
    fn refuses_odd_files() {
        let folder = Folder::new();
        let group = |id| entry("group", id, Place::Everywhere, &[]);
        let good = folder.write("good", &[node("a", Form::Old), Line::End]);
        let mut other = node("b", Form::Old);
        if let Line::Node(node) = &mut other {
            node.realm = "other".to_string();
        }
        let cases = [
            (vec![node("b", Form::Old), group("1")], "did not finish"),
            (vec![group("1"), Line::End], "does not begin with a node"),
            (
                vec![node("b", Form::Old), group("2"), group("1"), Line::End],
                "not in order",
            ),
            (vec![other, Line::End], "of two realms"),
            (vec![node("a", Form::Old), Line::End], "the same node"),
        ];
        for (lines, reason) in cases {
            let odd = folder.write("odd", &lines);
            let error = Comparison::read(&[good.clone(), odd]).err().unwrap();
            assert!(error.to_string().contains(reason), "{error}");
        }
        let error = Comparison::read(&[good]).err().unwrap();
        assert!(error.to_string().contains("at least two"), "{error}");
    }

    #[test]
    fn shards_survive_file() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("shards.json");
        let realm = RealmId::from_bytes([7; 32]);
        let shards = [shard(3), shard(17)].into_iter().collect();
        let [node, stranger] = [1, 2].map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public());
        let open = OpenShards {
            realm: realm.to_string(),
            nodes: vec![node.to_string()],
            shards,
        };
        open.write(&path).unwrap();
        assert_eq!(read_shards(&path, (&realm, &node)).unwrap(), open);
        let other = read_shards(&path, (&realm, &stranger)).unwrap_err();
        assert!(other.to_string().contains("without the file of this node"));
        assert!(open.write(&path).is_err(), "no file is replaced");

        let other = read_shards(&path, (&RealmId::from_bytes([8; 32]), &node)).unwrap_err();
        assert!(other.to_string().contains("this node is in realm"));
        for text in ["", "{}", r#"{"realm": "x", "shards": [], "more": 1}"#] {
            std::fs::write(&path, text).unwrap();
            let odd = read_shards(&path, (&realm, &node)).unwrap_err();
            assert!(odd.to_string().contains("names no shards"), "{odd}");
        }
    }
}
