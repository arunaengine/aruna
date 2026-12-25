//! The note that files of guests are deleted: which numbers of days hold and since when each is
//! shown, and from that the first moment a file may go.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::types::Key;

const NOTE_ROW: u8 = 6;
const DAY_MS: u64 = 86_400_000;

/// The numbers of days that hold for the files of an applet's guests, the highest first. A lower
/// number is added beside the higher ones, which hold until its own days have run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuestNote {
    entries: Vec<NoteEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct NoteEntry {
    days: u32,
    since_ms: u64,
}

impl GuestNote {
    /// Takes in the number of `days` set now and answers whether the note changed. A higher
    /// number replaces the lower ones and keeps their start, so it holds at once.
    pub fn show(&mut self, days: u32, now_ms: u64) -> bool {
        let before = self.entries.clone();
        let lower = (self.entries.iter()).filter(|entry| entry.days <= days);
        let since_ms = lower.map(|entry| entry.since_ms).min().unwrap_or(now_ms);
        self.entries.retain(|entry| entry.days > days);
        self.entries.push(NoteEntry { days, since_ms });
        self.entries != before
    }

    /// When a file handed in at `at_ms` may go at the earliest; `None` before any note. With 0
    /// it is the first moment at all.
    pub fn due_at(&self, at_ms: u64) -> Option<u64> {
        let due = |entry: &NoteEntry| {
            let days_ms = u64::from(entry.days) * DAY_MS;
            at_ms.max(entry.since_ms).saturating_add(days_ms)
        };
        self.entries.iter().map(due).min()
    }
}

/// The row of an applet's note in `APPLETS_KEYSPACE`, kept by its host node.
pub fn note_key(applet_id: Ulid) -> Key {
    let mut row = vec![NOTE_ROW];
    row.extend_from_slice(&applet_id.to_bytes());
    Key::from(row)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lower_days_wait() {
        let day = |days: u64| days * DAY_MS;
        let mut note = GuestNote::default();
        assert_eq!(note.due_at(0), None);
        assert!(note.show(30, day(100)));
        assert!(!note.show(30, day(101)), "the same number keeps its start");
        assert_eq!(note.due_at(day(1)), Some(day(130)));
        assert_eq!(note.due_at(day(110)), Some(day(140)));
        // Seven days from day 110 on; what the old number deletes sooner still goes then.
        assert!(note.show(7, day(110)));
        assert_eq!(note.due_at(day(1)), Some(day(117)));
        assert_eq!(note.due_at(day(120)), Some(day(127)));
        let mut late = GuestNote::default();
        late.show(30, day(100));
        late.show(7, day(128));
        assert_eq!(late.due_at(day(1)), Some(day(130)));
        assert_eq!(late.due_at(day(120)), Some(day(135)));
        // A higher number holds at once and counts from the start it finds.
        assert!(note.show(60, day(115)));
        assert_eq!(note.due_at(day(1)), Some(day(160)));
    }
}
