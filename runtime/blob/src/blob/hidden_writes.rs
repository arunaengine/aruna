//! Marks hidden files their writer still needs, so the hidden sweep never lists them as orphans.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

/// A write this long nears the age at which the sweep takes a hidden file for an orphan, so its
/// mark outlasts it by `RECORD_TIME`, in which the caller stores the row that names the file.
const LONG_WRITE: Duration = Duration::from_secs(30 * 60);
const RECORD_TIME: Duration = Duration::from_secs(60 * 60);

/// Hidden files being written, by backend path, and when the long writes among them ended.
#[derive(Clone, Debug, Default)]
pub(super) struct HiddenWrites(Arc<Mutex<HashMap<String, Option<Instant>>>>);

impl HiddenWrites {
    /// Marks the file at `backend_path` until the returned guard drops.
    pub(super) fn begin(&self, backend_path: &str) -> HiddenWrite {
        self.marks().insert(backend_path.to_string(), None);
        HiddenWrite {
            writes: self.clone(),
            backend_path: backend_path.to_string(),
            started: Instant::now(),
        }
    }

    /// Whether the file at `backend_path` is being written or was finished just now.
    pub(super) fn active(&self, backend_path: &str) -> bool {
        let marks = self.marks();
        marks.get(backend_path).is_some_and(|ended| !expired(ended))
    }

    fn marks(&self) -> MutexGuard<'_, HashMap<String, Option<Instant>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One running write of a hidden file.
#[derive(Debug)]
pub(super) struct HiddenWrite {
    writes: HiddenWrites,
    backend_path: String,
    started: Instant,
}

impl Drop for HiddenWrite {
    fn drop(&mut self) {
        let mut marks = self.writes.marks();
        marks.retain(|_, ended| !expired(ended));
        match self.started.elapsed() < LONG_WRITE {
            true => marks.remove(&self.backend_path),
            false => marks.insert(self.backend_path.clone(), Some(Instant::now())),
        };
    }
}

fn expired(ended: &Option<Instant>) -> bool {
    ended.is_some_and(|ended| ended.elapsed() >= RECORD_TIME)
}

#[cfg(test)]
mod tests {
    use super::*;

    // A running write marks its file however long it takes; only a long one leaves the mark
    // behind until its file can be recorded.
    #[tokio::test(start_paused = true)]
    async fn outlives_long_write() {
        let writes = HiddenWrites::default();
        let short = writes.begin("short");
        let long = writes.begin("long");
        assert!(writes.active("short") && !writes.active("other"));
        drop(short);
        assert!(!writes.active("short"));

        tokio::time::advance(RECORD_TIME * 5).await;
        assert!(writes.active("long"));
        drop(long);
        tokio::time::advance(RECORD_TIME - Duration::from_secs(1)).await;
        assert!(writes.active("long"));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!writes.active("long"));

        // The next finished write forgets the expired mark.
        drop(writes.begin("next"));
        assert!(writes.marks().is_empty());
    }
}
