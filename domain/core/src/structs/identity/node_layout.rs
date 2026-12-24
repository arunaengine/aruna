//! The storage layout number a node keeps beside its identity, and the fixed bytes of its row.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

/// The layout of the rows, keys and keyspaces this build reads and writes. It stays the same until
/// the first beta; from then on a change to a stored row shape, key layout or keyspace raises it.
pub const LAYOUT_NUMBER: u32 = 3;

/// The row of the node state keyspace that holds the layout number. No sync path reads it.
pub const LAYOUT_ROW: &[u8] = b"layout_number";

/// What the keys begin with of the rows of the node state keyspace that tell how far a database of
/// an earlier release was merged into this one. The prefix of its keyspaces here follows.
pub const MERGE_ROWS: &[u8] = b"merged_store/";

/// The row of the node state keyspace that `aruna-doctor migrate` leaves until the realm has decided
/// over its rights, users and settings. Its value names what is open.
pub const MIGRATION_ROW: &[u8] = b"open_migration";

/// The row of [`MERGE_ROWS`] for the keyspaces that begin with `prefix`.
pub fn merge_row(prefix: &str) -> Vec<u8> {
    [MERGE_ROWS, prefix.as_bytes()].concat()
}

/// How far a database of an earlier release was merged into the node database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum StoreMerge {
    /// Its rows here may be incomplete, so nobody may use them.
    Begun,
    /// Every row is here. The hash is that of its rows as they were merged.
    Done([u8; 32]),
}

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
