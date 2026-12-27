//! Counts the reads that hold kept copies, so no deletion takes a copy in use.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use aruna_core::errors::BlobError;
use aruna_core::stream::{BackendStream, StreamError};
use bytes::Bytes;

type Blob = BackendStream<Result<Bytes, StreamError>>;
type Pins = Arc<Mutex<HashMap<String, usize>>>;

/// Kept copies being read on this node, by backend path, with their reader counts; zero marks one
/// that is being deleted.
#[derive(Clone, Debug, Default)]
pub(super) struct ReadPins(Pins);

impl ReadPins {
    /// `blob` of the kept copy at `backend_path`, held until the stream ends or drops.
    pub(super) fn pin(&self, backend_path: String, blob: Blob) -> Blob {
        let pin = self.hold(&backend_path).ok();
        ReadPin::stream(pin, blob)
    }

    /// Holds the kept copy at `backend_path` against its deletion; refused once that began.
    pub(super) fn hold(&self, backend_path: &str) -> Result<ReadPin, BlobError> {
        let mut pins = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match pins.get_mut(backend_path) {
            Some(0) => {
                let message = "the kept copy is being deleted".to_string();
                return Err(BlobError::ReadError(message));
            }
            Some(count) => *count += 1,
            None => {
                pins.insert(backend_path.to_string(), 1);
            }
        }
        Ok(self.guard(backend_path))
    }

    /// Takes the file at `backend_path` for its deletion, so no read starts meanwhile; refused
    /// while a read holds it.
    pub(super) fn claim(&self, backend_path: &str) -> Result<ReadPin, BlobError> {
        let mut pins = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if pins.contains_key(backend_path) {
            return Err(BlobError::DeleteError(
                "the kept copy is in use".to_string(),
            ));
        }
        pins.insert(backend_path.to_string(), 0);
        Ok(self.guard(backend_path))
    }

    fn guard(&self, backend_path: &str) -> ReadPin {
        ReadPin {
            pins: self.0.clone(),
            backend_path: backend_path.to_string(),
        }
    }

    /// Whether a read holds the kept copy at `backend_path`.
    pub(super) fn held(&self, backend_path: &str) -> bool {
        let pins = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        pins.contains_key(backend_path)
    }
}

/// One read's hold on a kept copy, or the claim of its deletion.
#[derive(Debug)]
pub(super) struct ReadPin {
    pins: Pins,
    backend_path: String,
}

impl ReadPin {
    /// `blob`, which keeps `pin` until it ends or drops.
    pub(super) fn stream(pin: Option<Self>, blob: Blob) -> Blob {
        let Some(pin) = pin else {
            return blob;
        };
        blob.on_success(move || drop(pin))
    }
}

impl Drop for ReadPin {
    fn drop(&mut self) {
        let mut pins = self
            .pins
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(count) = pins.get_mut(&self.backend_path) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                pins.remove(&self.backend_path);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    fn blob() -> Blob {
        BackendStream(Box::pin(futures::stream::iter([Ok(Bytes::from_static(
            b"bytes",
        ))])))
    }

    // A copy is held while any of its reads streams, and free once the last one is dropped.
    #[test]
    fn held_until_dropped() {
        let pins = ReadPins::default();
        let first = pins.pin("copy".to_string(), blob());
        let second = pins.pin("copy".to_string(), blob());
        assert!(pins.held("copy"));
        assert!(!pins.held("other"));
        drop(first);
        assert!(pins.held("copy"));
        drop(second);
        assert!(!pins.held("copy"));
    }

    // A read that came to its end holds nothing, also while somebody keeps the stream.
    #[tokio::test]
    async fn ended_read_frees() {
        let pins = ReadPins::default();
        let mut read = pins.pin("copy".to_string(), blob());
        assert!(read.0.next().await.is_some() && pins.held("copy"));
        assert!(read.0.next().await.is_none());
        assert!(!pins.held("copy") && pins.claim("copy").is_ok());
    }
}
