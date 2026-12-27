//! The storage layout number a node keeps beside its identity, and the fixed bytes of its row.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

/// The layout of the rows, keys and keyspaces this build reads and writes. It stays the same until
/// the first beta; from then on a change to a stored row shape, key layout or keyspace raises it.
pub const LAYOUT_NUMBER: u32 = 3;

/// The row of the node state keyspace that holds the layout number. No sync path reads it.
pub const LAYOUT_ROW: &[u8] = b"layout_number";

/// The row of the node state keyspace that `aruna-doctor migrate` leaves until the realm has decided
/// over its rights, users and settings, which it does when all its nodes meet.
pub const MIGRATION_ROW: &[u8] = b"open_migration";

/// Inside the folder of a node, the finished new one while `aruna-doctor migrate` moves the entries
/// of the old one aside.
pub const NEW_NODE: &str = ".migrated";
/// The same folder while its entries move to their places.
pub const PLACED_NODE: &str = ".migrated-placed";

/// The most bytes of a page of a [`MigratedValue`], without its mark.
const PAGE_BYTES: usize = 256 * 1024;

/// A long value of a migrated node in the node state keyspace, which others read page by page.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MigratedValue {
    /// What this node brings to the decision over its realm.
    Part,
    /// The decision of the realm, which a node that comes later still needs.
    Decision,
}

impl MigratedValue {
    fn name(self) -> &'static [u8] {
        match self {
            Self::Part => b"migrated_part/",
            Self::Decision => b"realm_decision/",
        }
    }

    /// The row of the page `index`.
    pub fn row(self, index: u32) -> Vec<u8> {
        [self.name(), &index.to_be_bytes()].concat()
    }

    /// Whether the row `key` holds a page of any value or says how old it is.
    pub fn is_page(key: &[u8]) -> bool {
        let values = [Self::Part, Self::Decision];
        values.iter().any(|value| key.starts_with(value.name()))
    }

    /// The rows and values of all pages of `value`. Each value begins with a mark, 1 on the last.
    pub fn pages(self, value: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut pages: Vec<_> = value.chunks(PAGE_BYTES).collect();
        if pages.is_empty() {
            pages.push(&[]);
        }
        let last = pages.len() - 1;
        let page = |(index, bytes): (usize, &[u8])| {
            let mark = u8::from(index == last);
            (self.row(index as u32), [&[mark], bytes].concat())
        };
        pages.into_iter().enumerate().map(page).collect()
    }
}

/// The row that says since when, in milliseconds by its own clock, a node knows that its realm went on
/// with the decision. It lies beside the pages of the decision.
pub const DECIDED_ROW: &[u8] = b"realm_decision/since";

/// A page of a [`MigratedValue`] with the time in milliseconds for which its realm went on with it.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ValuePage {
    pub bytes: Vec<u8>,
    pub age_ms: u64,
}

/// Why a page of another migrated node did not arrive.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PageError {
    /// This node itself could not ask, which says nothing about the other one.
    #[error("{0}")]
    Local(String),
    /// The node could not be reached at all.
    #[error("{0}")]
    Silent(String),
    /// The node is there, but gave no page.
    #[error("{0}")]
    Refused(String),
    /// The node is there, and this one is no node of its realm any more.
    #[error("its realm went on without this node, which can only join again as a new one")]
    NoMember,
}

/// The row of the node state keyspace that names the release `aruna-doctor migrate` took the data
/// from. A node of the first release that it takes has none.
pub const SOURCE_ROW: &[u8] = b"migrated_from";

/// Exit status of a node that refused its database for another layout number, so a supervisor
/// tells "use the release that wrote the data" apart from a crash (1).
pub const REFUSED_EXIT_CODE: i32 = 81;

/// The stored bytes of a layout number.
pub fn encode_layout(number: u32) -> [u8; 4] {
    // Four big-endian bytes instead of a postcard row: a fixed width with no fields, so this
    // row never needs a migration of its own.
    number.to_be_bytes()
}

/// Reads stored layout bytes; anything but exactly four bytes is unreadable.
pub fn decode_layout(bytes: &[u8]) -> Result<u32, UnreadableLayout> {
    let bytes: [u8; 4] = bytes.try_into().map_err(|_| UnreadableLayout {
        length: bytes.len(),
    })?;
    Ok(u32::from_be_bytes(bytes))
}

/// A stored layout number that is not four bytes long.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the stored layout number has {length} bytes instead of 4")]
pub struct UnreadableLayout {
    pub length: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_hold_value() {
        for (length, count) in [(0, 1), (1, 1), (PAGE_BYTES, 1), (PAGE_BYTES + 1, 2)] {
            let value = vec![7; length];
            let pages = MigratedValue::Part.pages(&value);
            assert_eq!(pages.len(), count);
            let marks: Vec<_> = pages.iter().map(|(_, page)| page[0]).collect();
            assert_eq!(marks.iter().position(|mark| *mark == 1), Some(count - 1));
            let joined: Vec<_> = pages.iter().flat_map(|(_, page)| &page[1..]).collect();
            assert!(joined.len() == length && joined.iter().all(|byte| **byte == 7));
            assert!(pages.is_sorted_by_key(|(row, _)| row));
        }
        assert_ne!(MigratedValue::Part.row(0), MigratedValue::Decision.row(0));
    }

    #[test]
    fn layout_round_trips() {
        assert_eq!(encode_layout(1), [0, 0, 0, 1]);
        assert_eq!(encode_layout(0x0102_0304), [1, 2, 3, 4]);
        assert_eq!(
            decode_layout(&encode_layout(LAYOUT_NUMBER)),
            Ok(LAYOUT_NUMBER)
        );
        assert_eq!(decode_layout(&[0, 0, 1, 0]), Ok(256));
    }

    #[test]
    fn exit_code_distinct() {
        // A supervisor reads the code alone: it must not collide with a stop, a crash or a wipe.
        let taken = [
            0,
            1,
            crate::device_wipe::WIPED_EXIT_CODE,
            crate::device_wipe::INCOMPLETE_EXIT_CODE,
        ];
        assert!(!taken.contains(&REFUSED_EXIT_CODE));
    }

    #[test]
    fn rejects_other_lengths() {
        assert_eq!(decode_layout(&[]), Err(UnreadableLayout { length: 0 }));
        assert_eq!(decode_layout(&[1]), Err(UnreadableLayout { length: 1 }));
        assert_eq!(
            decode_layout(&[0, 0, 0, 0, 1]),
            Err(UnreadableLayout { length: 5 })
        );
    }
}
