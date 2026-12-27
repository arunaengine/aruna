//! Names the place where a storage keeps its files and how far the realm confirmed it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::id::NodeId;
use crate::structs::storage::group_backend::GroupBackendKind;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use ulid::Ulid;

/// Where a storage keeps its files at the provider, in one normal form.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StoragePlace {
    pub kind: GroupBackendKind,
    pub address: String,
    pub account: String,
    pub bucket: String,
    /// The names of the folder, outermost first.
    pub folder: Vec<String>,
}

impl StoragePlace {
    /// Whether both lie in one bucket and one folder is the other or lies inside it.
    pub fn overlaps(&self, other: &Self) -> bool {
        (self.kind, &self.address, &self.account, &self.bucket)
            == (other.kind, &other.address, &other.account, &other.bucket)
            && (self.folder.starts_with(&other.folder) || other.folder.starts_with(&self.folder))
    }
}

/// A connection a server asks the others about.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlaceAsk {
    pub place: StoragePlace,
    pub backend_id: Ulid,
    /// The connection is new and goes again when another one has the place.
    pub connecting: bool,
}

/// What a server has at an asked place, the weightiest last. It names no group and no storage.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum PlaceFound {
    Free,
    /// Free here, but the asking server does not know every server yet, so it asks again.
    Unsure,
    /// Another connection that gives way.
    Yields,
    /// Another connection that stays.
    Stays,
}

/// How far the realm confirmed a place, kept as text in the settings of its storage.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlaceState {
    /// Rises when the servers have to be asked again, so an answer on its way no longer counts.
    pub round: u32,
    /// Made before this check or restored from a backup, so it is never switched off.
    pub kept: bool,
    /// On a personal computer. No server can ask it, so it leaves all files at the provider.
    pub device: bool,
    /// The servers with another connection to the place, `false` for one that only tried it. Its
    /// refusal may have been lost, so it is asked again.
    pub taken: BTreeMap<NodeId, bool>,
    /// The servers known when they were asked last.
    pub asked: BTreeSet<NodeId>,
    /// The servers that still have to answer; `None` before the first question.
    pub waiting: Option<BTreeSet<NodeId>>,
}

impl PlaceState {
    pub fn confirmed(&self) -> bool {
        self.waiting.as_ref().is_some_and(BTreeSet::is_empty)
    }

    /// Whether another connection to the place is known. Then both leave the files there.
    pub fn met(&self) -> bool {
        self.taken.values().any(|met| *met)
    }
}
