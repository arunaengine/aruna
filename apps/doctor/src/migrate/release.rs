//! Tells which release wrote the data of a stopped node. The first step leaves the same storage
//! layout for both, and some steps are right for only one of them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::kinds::{Entry, Kind, kind_in};
use super::rows::{OldNode, decode};
use crate::migrate::refused;
use aruna_core::auth::{MAX_TOKEN_LIFETIME, REVOCATION_GRACE_SECS};
use aruna_core::keyspaces::{
    COMPUTE_DEPARTURE_KEYSPACE, DOCUMENT_STATE_KEYSPACE, TASK_TIMER_KEYSPACE,
};
use aruna_core::node::state::{LAST_CONTACT_KEY, START_FENCE_KEY};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::reducer::revocation::revoked_token_entry;
use aruna_core::user::id::UserId;
use clap::ValueEnum;
use commonstorage::backup::BackupError;
use serde::{Deserialize, Serialize};
use std::fmt::{self, Display, Formatter};

/// What a refusal names, since data of any other build was never tried.
pub(super) const TAKEN: &str = "Only data of the releases 3.0.0-alpha.159, 3.0.0-alpha.231 and \
     3.0.0-alpha.232 can be taken.";
/// The longest time in seconds between a revocation and its end that release 3.0.0-alpha.159 can
/// write, with room for the time between the two clock readings.
const LATEST_END: u64 = MAX_TOKEN_LIFETIME + 2 * REVOCATION_GRACE_SECS;

/// A release whose data `migrate` takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
pub enum Release {
    #[value(name = "3.0.0-alpha.159")]
    Alpha159,
    /// Stores everything as the next one, so only the operator names it and [`Release::of`] answers
    /// the next one.
    #[value(name = "3.0.0-alpha.231")]
    Alpha231,
    #[value(name = "3.0.0-alpha.232")]
    Alpha232,
}

impl Release {
    /// The release that wrote `old`. Traces of the later one decide, and a server that ran without
    /// leaving one is of the earlier one. One that never ran shows nothing, so it has to be `named`.
    pub(super) fn of(old: &OldNode, named: Option<Self>) -> Result<Self, BackupError> {
        let traces = later_traces(old)?;
        match named {
            Some(Self::Alpha159) if !traces.is_empty() => Err(refused(format!(
                "this node does not come from release {}, since it holds {}",
                Self::Alpha159,
                traces.join(", ")
            ))),
            Some(Self::Alpha231) => Ok(Self::Alpha232),
            _ if !traces.is_empty() => Ok(Self::Alpha232),
            None if !old.holds_rows(TASK_TIMER_KEYSPACE)? => Err(refused(format!(
                "this node never ran for long enough to show which release wrote it. Name that \
                 release with `--release`. {TAKEN}"
            ))),
            named => Ok(named.unwrap_or(Self::Alpha159)),
        }
    }

    /// The entry `name` of the node folder that only the later release makes: files that were half
    /// written through a file server. No row names one of them, or the migration stops.
    pub(super) fn left_entry(self, name: &str) -> Option<Entry> {
        (self == Self::Alpha232 && name == "vfs-stage").then_some(Entry::Remade)
    }

    /// The release of a migrated node, from the row that `migrate` leaves for the later one.
    pub(super) fn noted(note: Option<&[u8]>) -> Result<Self, BackupError> {
        match note {
            None => Ok(Self::Alpha159),
            Some(note) if note == Self::Alpha232.to_string().as_bytes() => Ok(Self::Alpha232),
            Some(_) => Err(refused(
                "the node comes from an unknown release".to_string(),
            )),
        }
    }
}

impl Display for Release {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Alpha159 => "3.0.0-alpha.159",
            Self::Alpha231 => "3.0.0-alpha.231",
            Self::Alpha232 => "3.0.0-alpha.232",
        })
    }
}

/// One revocation in the state of the realm settings.
pub(super) struct RevokedEnd<'a> {
    pub(super) hash: &'a str,
    pub(super) owner: UserId,
    /// Whether the earlier release can have written it, by the time between its event and its end.
    pub(super) is_early: bool,
}

pub(super) fn revoked_ends(state: &AdminDocumentState) -> impl Iterator<Item = RevokedEnd<'_>> {
    state.user_subject_ids.iter().filter_map(|(path, version)| {
        let (hash, ends_at, owner) = revoked_token_entry(path)?;
        let made_at = version.dot.event_id.timestamp_ms() / 1000;
        Some(RevokedEnd {
            hash,
            owner,
            is_early: ends_at.saturating_sub(made_at) <= LATEST_END,
        })
    })
}

/// What `old` holds that release 3.0.0-alpha.159 never wrote. A server of the later one raises its
/// fence at a start if there is another management node to meet, and notes the time before it lowers
/// the fence. The only management node of a realm notes the time at once.
fn later_traces(old: &OldNode) -> Result<Vec<String>, BackupError> {
    let mut traces = Vec::new();
    for key in [LAST_CONTACT_KEY, START_FENCE_KEY] {
        if old.get(COMPUTE_DEPARTURE_KEYSPACE, key)?.is_some() {
            traces.push(format!("the row {}", String::from_utf8_lossy(key)));
        }
    }
    for name in old.names()? {
        let is_absent = |release| matches!(kind_in(release, &name), Some(Kind::Absent));
        let is_later = is_absent(Release::Alpha159) && !is_absent(Release::Alpha232);
        if is_later && old.holds_rows(&name)? {
            traces.push(format!("rows of the keyspace {name}"));
        }
    }
    for row in old.rows(DOCUMENT_STATE_KEYSPACE)? {
        // An unreadable state stops its own step.
        let Ok(state) = decode::<AdminDocumentState>(&row?.1) else {
            continue;
        };
        if revoked_ends(&state).any(|end| !end.is_early) {
            traces.push("the end of a revoked token that only a later release writes".to_string());
        }
    }
    Ok(traces)
}

#[cfg(test)]
#[path = "release_tests.rs"]
pub(super) mod tests;
