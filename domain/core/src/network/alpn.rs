//! Names the ALPN protocol identifiers and which node kinds may serve or dial each one.
//! The version suffix is the whole compatibility contract, with no fallback and no downgrade.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::structs::identity::realm::RealmNodeKind;

/// Reason a node closes an open connection once its realm configuration stops admitting the peer.
pub const MEMBERSHIP_CLOSE: &str = "realm membership";

/// Reason a node refuses a new connection from a peer its realm configuration does not admit.
pub const ADMISSION_CLOSE: &str = "realm admission";

/// Which side of a connection is being judged. The same table answers all
/// three, so a protocol that is one-directional for a node kind says so in one
/// place instead of in three checks that can drift apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlpnRole {
    /// A remote key dialing this node.
    PeerInbound,
    /// This node accepting the protocol for itself.
    LocalServe,
    /// This node dialing the protocol at someone else.
    LocalDial,
}

impl AlpnRole {
    /// Every role, so the matrix contract test covers all of them.
    pub const ALL: [AlpnRole; 3] = [
        AlpnRole::PeerInbound,
        AlpnRole::LocalServe,
        AlpnRole::LocalDial,
    ];
}

/// Application Layer Protocol Negotiation identifiers for Aruna streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Alpn {
    /// DHT RPC protocol
    Dht,
    /// BAO content streaming protocol
    Bao,
    /// Durable document sync protocol
    DocumentSync,
    /// Metadata bootstrap protocol
    Metadata,
    /// Lazy Aruna-native reference reads
    NativeReference,
    /// Notification delivery protocol
    Notification,
    /// Shard holder-manifest exchange protocol
    Shard,
    /// Placement-routed durable job control protocol
    JobControl,
    /// Heartbeats with live telemetry, held in memory only
    Heartbeat,
}

impl Alpn {
    /// Every protocol, so a matrix or dispatch review can iterate all of them.
    pub const ALL: [Alpn; 9] = [
        Alpn::Dht,
        Alpn::Bao,
        Alpn::DocumentSync,
        Alpn::Metadata,
        Alpn::NativeReference,
        Alpn::Notification,
        Alpn::Shard,
        Alpn::JobControl,
        Alpn::Heartbeat,
    ];

    /// ALPN and node-kind allow matrix enforced at both connection ends. Unknown kinds retain provisional
    /// admission behavior. User devices read and forward, but never serve sync, shard, or job control.
    pub const fn permits(&self, kind: Option<&RealmNodeKind>, role: AlpnRole) -> bool {
        match kind {
            None | Some(RealmNodeKind::Management) | Some(RealmNodeKind::Server) => true,
            Some(RealmNodeKind::User { .. }) => match self {
                Alpn::Dht
                | Alpn::Bao
                | Alpn::Metadata
                | Alpn::NativeReference
                | Alpn::Notification => true,
                Alpn::DocumentSync | Alpn::Shard | Alpn::Heartbeat => false,
                Alpn::JobControl => match role {
                    AlpnRole::PeerInbound | AlpnRole::LocalDial => true,
                    AlpnRole::LocalServe => false,
                },
            },
        }
    }

    pub const fn as_bytes(&self) -> &'static [u8] {
        match self {
            Alpn::Dht => b"aruna/dht/2",
            Alpn::Bao => b"aruna/bao/2",
            Alpn::DocumentSync => irokle::net::IROKLE_SYNC_ALPN,
            Alpn::Metadata => b"aruna/metadata/4",
            Alpn::NativeReference => b"aruna/native/2",
            Alpn::Notification => b"aruna/notification/1",
            Alpn::Shard => b"aruna/shard/2",
            Alpn::JobControl => b"aruna/job-control/3",
            Alpn::Heartbeat => b"aruna/heartbeat/1",
        }
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        match bytes {
            b"aruna/dht/2" => Some(Alpn::Dht),
            b"aruna/bao/2" => Some(Alpn::Bao),
            irokle::net::IROKLE_SYNC_ALPN => Some(Alpn::DocumentSync),
            b"aruna/metadata/4" => Some(Alpn::Metadata),
            b"aruna/native/2" => Some(Alpn::NativeReference),
            b"aruna/notification/1" => Some(Alpn::Notification),
            b"aruna/shard/2" => Some(Alpn::Shard),
            b"aruna/job-control/3" => Some(Alpn::JobControl),
            b"aruna/heartbeat/1" => Some(Alpn::Heartbeat),
            _ => None,
        }
    }
}

impl std::fmt::Display for Alpn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Alpn::Dht => write!(f, "aruna/dht/2"),
            Alpn::Bao => write!(f, "aruna/bao/2"),
            Alpn::DocumentSync => match std::str::from_utf8(irokle::net::IROKLE_SYNC_ALPN) {
                Ok(value) => write!(f, "{value}"),
                Err(_) => write!(f, "<invalid-document-sync-alpn>"),
            },
            Alpn::Metadata => write!(f, "aruna/metadata/4"),
            Alpn::NativeReference => write!(f, "aruna/native/2"),
            Alpn::Notification => write!(f, "aruna/notification/1"),
            Alpn::Shard => write!(f, "aruna/shard/2"),
            Alpn::JobControl => write!(f, "aruna/job-control/3"),
            Alpn::Heartbeat => write!(f, "aruna/heartbeat/1"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_alpn_roundtrip() {
        assert_eq!(Alpn::from_bytes(Alpn::Dht.as_bytes()), Some(Alpn::Dht));
        assert_eq!(Alpn::from_bytes(Alpn::Bao.as_bytes()), Some(Alpn::Bao));
        assert_eq!(
            Alpn::from_bytes(Alpn::DocumentSync.as_bytes()),
            Some(Alpn::DocumentSync)
        );
        assert_eq!(
            Alpn::from_bytes(Alpn::Metadata.as_bytes()),
            Some(Alpn::Metadata)
        );
        assert_eq!(
            Alpn::from_bytes(Alpn::NativeReference.as_bytes()),
            Some(Alpn::NativeReference)
        );
        assert_eq!(
            Alpn::from_bytes(Alpn::Notification.as_bytes()),
            Some(Alpn::Notification)
        );
        assert_eq!(Alpn::from_bytes(Alpn::Shard.as_bytes()), Some(Alpn::Shard));
        assert_eq!(
            Alpn::from_bytes(Alpn::JobControl.as_bytes()),
            Some(Alpn::JobControl)
        );
    }

    #[test]
    fn all_is_complete() {
        // `ALL` drives the accept-matrix contract test; a missing or duplicated
        // entry would leave a protocol unpinned.
        let mut seen = std::collections::BTreeSet::new();
        for alpn in Alpn::ALL {
            assert_eq!(Alpn::from_bytes(alpn.as_bytes()), Some(alpn));
            assert!(seen.insert(alpn));
        }
        assert_eq!(seen.len(), Alpn::ALL.len());
    }

    #[test]
    fn test_alpn_unknown() {
        assert_eq!(Alpn::from_bytes(b"unknown"), None);
    }

    #[test]
    fn refuses_predecessor_alpns() {
        // An old peer must fail ALPN negotiation instead of decoding new frames
        // as if they were its own.
        for predecessor in [
            b"aruna/bao/1".as_slice(),
            b"aruna/metadata/1".as_slice(),
            b"aruna/job-control/1".as_slice(),
            b"aruna/metadata/2".as_slice(),
            b"aruna/metadata/3".as_slice(),
            b"aruna/shard/1".as_slice(),
            b"aruna/native/1".as_slice(),
            b"aruna/job-control/2".as_slice(),
        ] {
            assert_eq!(Alpn::from_bytes(predecessor), None);
        }
    }

    #[test]
    fn advertises_display_bytes() {
        // Accept lists use `as_bytes` and diagnostics use `Display`; a peer that
        // dials the displayed name must reach the same protocol.
        for alpn in [
            Alpn::Dht,
            Alpn::Bao,
            Alpn::Metadata,
            Alpn::NativeReference,
            Alpn::Notification,
            Alpn::Shard,
            Alpn::JobControl,
        ] {
            assert_eq!(alpn.to_string().as_bytes(), alpn.as_bytes());
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 512,
            rng_seed: proptest::test_runner::RngSeed::Fixed(0xa1b2_2026),
            failure_persistence: None,
            ..proptest::prelude::ProptestConfig::default()
        })]

        #[test]
        fn decodes_known_only(bytes in alpn_bytes()) {
            let expected = Alpn::ALL.into_iter().find(|alpn| alpn.as_bytes() == bytes.as_slice());
            proptest::prop_assert_eq!(Alpn::from_bytes(&bytes), expected);
        }
    }

    // Edited known names reach the near misses that uniform bytes never produce.
    fn alpn_bytes() -> impl proptest::strategy::Strategy<Value = Vec<u8>> {
        use proptest::prelude::*;
        prop_oneof![
            proptest::collection::vec(any::<u8>(), 0..24),
            (0..Alpn::ALL.len(), 0u8..4, any::<usize>(), any::<u8>()).prop_map(
                |(index, kind, at, value)| {
                    let known = Alpn::ALL[index].as_bytes();
                    match kind {
                        3 => known.to_vec(),
                        _ => crate::testing::mutated(known, kind, at, value),
                    }
                }
            ),
        ]
    }
}
