//! Remembers the peers that did not answer lately, so that no batch waits for them again.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::PEER_SYNC_TIMEOUT;
use crate::error::{NetError, Result};
use irokle::PeerId;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;
use tokio::time::{Instant, timeout};

/// How long a silent peer is passed over, unless it is heard of earlier. Its records stay in the
/// outbox, and irokle goes on trying it in the background.
const AWAY_PAUSE: Duration = Duration::from_secs(120);

/// Until when each silent peer is passed over.
#[derive(Default)]
pub(super) struct AwayPeers(Mutex<BTreeMap<PeerId, Instant>>);

impl AwayPeers {
    /// Runs one exchange with `peer`, or none while it is passed over.
    pub(super) async fn exchange<T>(
        &self,
        peer: PeerId,
        run: impl Future<Output = T>,
    ) -> Result<T> {
        let until = self.0.lock().get(&peer).copied();
        if until.is_some_and(|until| Instant::now() < until) {
            let message = format!("peer {peer} did not answer lately");
            return Err(NetError::Connection(message));
        }
        match timeout(PEER_SYNC_TIMEOUT, run).await {
            Ok(answer) => {
                self.heard(&peer);
                Ok(answer)
            }
            Err(_) => {
                self.0.lock().insert(peer, Instant::now() + AWAY_PAUSE);
                Err(NetError::Timeout(PEER_SYNC_TIMEOUT))
            }
        }
    }

    pub(super) fn heard(&self, peer: &PeerId) {
        self.0.lock().remove(peer);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{pending, ready};

    // A silent peer costs one wait, not one for each batch, and is back once it is heard of.
    #[tokio::test(start_paused = true)]
    async fn silent_peer_passed() {
        let (away, peer) = (AwayPeers::default(), PeerId::from_bytes([7; 32]));
        let silent = away.exchange(peer, pending::<()>()).await;
        assert!(matches!(silent, Err(NetError::Timeout(_))));
        let started = Instant::now();
        let passed = away.exchange(peer, pending::<()>()).await;
        assert!(matches!(passed, Err(NetError::Connection(_))));
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert!(
            away.exchange(PeerId::from_bytes([8; 32]), ready(()))
                .await
                .is_ok()
        );
        away.heard(&peer);
        assert!(away.exchange(peer, ready(())).await.is_ok());

        assert!(away.exchange(peer, pending::<()>()).await.is_err());
        tokio::time::advance(AWAY_PAUSE).await;
        assert!(away.exchange(peer, ready(())).await.is_ok());
    }
}
