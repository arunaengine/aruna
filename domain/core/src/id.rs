//! Defines node, DHT key and topic identifiers plus short display and XOR distance helpers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::structs::identity::realm::RealmId;
use crate::types::GroupId;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::str::FromStr;
use ulid::Ulid;

pub type NodeId = iroh::PublicKey;
/// An Ed25519 signature by a node key.
pub type Signature = iroh::Signature;

/// Node ids one thread remembers as checked.
const CHECKED_NODES: usize = 4096;

pub const DISPLAY_ID_CHARS: usize = 8;
pub const HEX_PREFIX_BYTES: usize = 8;

const PREFIX_REALM: u8 = b'r';
const PREFIX_NODE: u8 = b'n';
const PREFIX_GROUP: u8 = b'g';
const PREFIX_METADATA: u8 = b'm';
const PREFIX_USERS: u8 = b'u';

/// Parses a node id; `None` when it is no valid key. Checking a key costs far more than comparing
/// it, so each thread remembers the ids it has checked.
pub fn parse_node(text: &str) -> Option<NodeId> {
    thread_local! {
        static CHECKED: RefCell<HashMap<String, NodeId>> = RefCell::default();
    }
    CHECKED.with_borrow_mut(|checked| {
        if let Some(node_id) = checked.get(text) {
            return Some(*node_id);
        }
        let node_id = NodeId::from_str(text).ok()?;
        remember(checked, text.to_string(), node_id);
        Some(node_id)
    })
}

/// Reads a node id of a stored row or event as serde does, but checks each key once per thread.
pub fn stored_node<'de, D: Deserializer<'de>>(deserializer: D) -> Result<NodeId, D::Error> {
    StoredNode::deserialize(deserializer).map(|node| node.0)
}

/// Reads a list of node ids like [`stored_node`].
pub fn stored_nodes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<NodeId>, D::Error> {
    let nodes = Vec::<StoredNode>::deserialize(deserializer)?;
    Ok(nodes.into_iter().map(|node| node.0).collect())
}

struct StoredNode(NodeId);

impl<'de> Deserialize<'de> for StoredNode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let node_id = match deserializer.is_human_readable() {
            true => parse_node(&String::deserialize(deserializer)?),
            false => check_node(&<[u8; 32]>::deserialize(deserializer)?),
        };
        node_id
            .map(Self)
            .ok_or_else(|| D::Error::custom("invalid node id"))
    }
}

fn check_node(bytes: &[u8; 32]) -> Option<NodeId> {
    thread_local! {
        static CHECKED: RefCell<HashMap<[u8; 32], NodeId>> = RefCell::default();
    }
    CHECKED.with_borrow_mut(|checked| {
        if let Some(node_id) = checked.get(bytes) {
            return Some(*node_id);
        }
        let node_id = NodeId::from_bytes(bytes).ok()?;
        remember(checked, *bytes, node_id);
        Some(node_id)
    })
}

fn remember<K: Eq + Hash>(checked: &mut HashMap<K, NodeId>, key: K, node_id: NodeId) {
    if checked.len() >= CHECKED_NODES {
        checked.clear();
    }
    checked.insert(key, node_id);
}

#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize, PartialOrd, Ord)]
pub enum TopicId {
    Realm(RealmId),
    Node(NodeId),
    Group(GroupId),
    Metadata(Ulid),
    Users(RealmId),
}

impl TopicId {
    #[inline]
    pub fn realm(id: RealmId) -> Self {
        Self::Realm(id)
    }

    #[inline]
    pub fn node(id: NodeId) -> Self {
        Self::Node(id)
    }

    #[inline]
    pub fn group(id: GroupId) -> Self {
        Self::Group(id)
    }

    #[inline]
    pub fn metadata(id: Ulid) -> Self {
        Self::Metadata(id)
    }

    #[inline]
    pub fn users(id: RealmId) -> Self {
        Self::Users(id)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        match self {
            Self::Realm(realm_id) => {
                let mut buf = Vec::with_capacity(33);
                buf.push(PREFIX_REALM);
                buf.extend_from_slice(realm_id.as_bytes());
                buf
            }
            Self::Node(pubkey) => {
                let mut buf = Vec::with_capacity(33);
                buf.push(PREFIX_NODE);
                buf.extend_from_slice(pubkey.as_bytes());
                buf
            }
            Self::Group(group_id) => {
                let mut buf = Vec::with_capacity(17);
                buf.push(PREFIX_GROUP);
                buf.extend_from_slice(&group_id.to_bytes());
                buf
            }
            Self::Metadata(document_id) => {
                let mut buf = Vec::with_capacity(17);
                buf.push(PREFIX_METADATA);
                buf.extend_from_slice(&document_id.to_bytes());
                buf
            }
            Self::Users(realm_id) => {
                let mut buf = Vec::with_capacity(33);
                buf.push(PREFIX_USERS);
                buf.extend_from_slice(realm_id.as_bytes());
                buf
            }
        }
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() {
            return None;
        }
        let prefix = bytes[0];
        let payload = &bytes[1..];

        match prefix {
            PREFIX_REALM => {
                if payload.len() != 32 {
                    return None;
                }
                let bytes: [u8; 32] = payload.try_into().ok()?;
                Some(Self::Realm(RealmId::from_bytes(bytes)))
            }
            PREFIX_NODE => {
                if payload.len() != 32 {
                    return None;
                }
                let bytes: [u8; 32] = payload.try_into().ok()?;
                Some(Self::Node(NodeId::from_bytes(&bytes).ok()?))
            }
            PREFIX_GROUP => {
                if payload.len() != 16 {
                    return None;
                }
                let bytes: [u8; 16] = payload.try_into().ok()?;
                Some(Self::Group(GroupId::from_bytes(bytes)))
            }
            PREFIX_METADATA => {
                if payload.len() != 16 {
                    return None;
                }
                let bytes: [u8; 16] = payload.try_into().ok()?;
                Some(Self::Metadata(Ulid::from_bytes(bytes)))
            }
            PREFIX_USERS => {
                if payload.len() != 32 {
                    return None;
                }
                let bytes: [u8; 32] = payload.try_into().ok()?;
                Some(Self::Users(RealmId::from_bytes(bytes)))
            }
            _ => None,
        }
    }
}

impl fmt::Debug for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Realm(id) => write!(f, "TopicId::Realm({id})"),
            Self::Node(id) => write!(f, "TopicId::Node({id})"),
            Self::Group(id) => write!(f, "TopicId::Group({id})"),
            Self::Metadata(id) => write!(f, "TopicId::Metadata({id})"),
            Self::Users(id) => write!(f, "TopicId::Users({id})"),
        }
    }
}

impl fmt::Display for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Realm(id) => write!(f, "r:{id}"),
            Self::Node(id) => write!(f, "n:{id}"),
            Self::Group(id) => write!(f, "g:{id}"),
            Self::Metadata(id) => write!(f, "m:{id}"),
            Self::Users(id) => write!(f, "u:{id}"),
        }
    }
}

pub trait NodeIdExt {
    fn xor_distance(&self, other: &NodeId) -> [u8; 32];
    fn bucket_index(&self, other: &NodeId) -> usize;
}

impl NodeIdExt for NodeId {
    #[inline]
    fn xor_distance(&self, other: &NodeId) -> [u8; 32] {
        xor_distance_32(self.as_bytes(), other.as_bytes())
    }

    #[inline]
    fn bucket_index(&self, other: &NodeId) -> usize {
        let distance = self.xor_distance(other);
        for (byte_idx, &byte) in distance.iter().enumerate() {
            if byte != 0 {
                return byte_idx * 8 + byte.leading_zeros() as usize;
            }
        }
        256
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, PartialOrd, Ord)]
pub struct DhtKeyId([u8; 32]);

impl DhtKeyId {
    #[inline]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    #[inline]
    pub fn from_data(data: &[u8]) -> Self {
        Self(*blake3::hash(data).as_bytes())
    }
}

impl fmt::Debug for DhtKeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DhtKeyId({})", hex_prefix(&self.0))
    }
}

impl fmt::Display for DhtKeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", hex_prefix(&self.0))
    }
}

impl From<[u8; 32]> for DhtKeyId {
    fn from(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

pub fn short_display_id(id: impl fmt::Display) -> String {
    id.to_string().chars().take(DISPLAY_ID_CHARS).collect()
}

pub fn hex_prefix(bytes: &[u8]) -> String {
    hex_prefix_bytes(bytes, HEX_PREFIX_BYTES)
}

pub fn hex_prefix_bytes(bytes: &[u8], max_bytes: usize) -> String {
    hex::encode(&bytes[..bytes.len().min(max_bytes)])
}

/// Compute XOR distance between two 32-byte values.
#[inline]
pub fn xor_distance_32(a: &[u8; 32], b: &[u8; 32]) -> [u8; 32] {
    let mut result = [0u8; 32];
    for (i, byte) in result.iter_mut().enumerate() {
        *byte = a[i] ^ b[i];
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_node_id(seed: u8) -> NodeId {
        let mut seed_bytes = [0u8; 32];
        seed_bytes[0] = seed;
        let secret = iroh::SecretKey::from_bytes(&seed_bytes);
        secret.public()
    }

    #[test]
    fn node_distance_symmetric() {
        let a = make_node_id(1);
        let b = make_node_id(2);
        assert_eq!(a.xor_distance(&b), b.xor_distance(&a));
        assert_eq!(a.xor_distance(&a), [0x00; 32]);
    }

    #[test]
    fn test_bucket_index() {
        let a = make_node_id(1);
        let b = make_node_id(2);
        let c = make_node_id(3);

        assert_eq!(a.bucket_index(&a), 256);

        let idx_ab = a.bucket_index(&b);
        let idx_ac = a.bucket_index(&c);
        assert!(idx_ab < 256);
        assert!(idx_ac < 256);
    }

    #[test]
    fn dht_key_deterministic() {
        let key1 = DhtKeyId::from_data(b"hello");
        let key2 = DhtKeyId::from_data(b"hello");
        let key3 = DhtKeyId::from_data(b"world");
        assert_eq!(key1, key2);
        assert_ne!(key1, key3);
    }

    #[test]
    fn display_prefixes_stable() {
        assert_eq!(hex_prefix(&[0xab; 16]), "abababababababab");
        assert_eq!(hex_prefix_bytes(&[0xab; 2], 8), "abab");
        assert_eq!(short_display_id("abcdef123456"), "abcdef12");
    }

    // A remembered id parses to the same key, and a text that is no key is refused every time.
    #[test]
    fn parses_known_nodes() {
        let node_id = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
        for _ in 0..2 {
            assert_eq!(parse_node(&node_id.to_string()), Some(node_id));
            assert_eq!(parse_node("no key"), None);
        }
    }

    #[test]
    fn topic_id_roundtrip() {
        let realm_id = RealmId::from_bytes([4u8; 32]);
        let topic = TopicId::realm(realm_id);
        let bytes = topic.to_bytes();
        let parsed = TopicId::from_bytes(&bytes).unwrap();
        assert_eq!(topic, parsed);
    }

    #[test]
    fn group_topic_roundtrip() {
        let topic = TopicId::group(GroupId::generate());
        let bytes = topic.to_bytes();
        assert_eq!(bytes[0], PREFIX_GROUP);
        let parsed = TopicId::from_bytes(&bytes).unwrap();
        assert_eq!(topic, parsed);
    }

    #[test]
    fn metadata_topic_roundtrip() {
        let topic = TopicId::metadata(Ulid::from_bytes([9u8; 16]));
        let bytes = topic.to_bytes();
        assert_eq!(bytes[0], PREFIX_METADATA);
        let parsed = TopicId::from_bytes(&bytes).unwrap();
        assert_eq!(topic, parsed);
    }

    #[test]
    fn users_topic_roundtrip() {
        let topic = TopicId::users(RealmId::from_bytes([10u8; 32]));
        let bytes = topic.to_bytes();
        assert_eq!(bytes[0], PREFIX_USERS);
        let parsed = TopicId::from_bytes(&bytes).unwrap();
        assert_eq!(topic, parsed);
    }

    #[test]
    fn stored_nodes_match() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Row {
            #[serde(deserialize_with = "stored_node")]
            one: NodeId,
            #[serde(deserialize_with = "stored_nodes")]
            many: Vec<NodeId>,
        }
        let node = |seed: u8| iroh::SecretKey::from_bytes(&[seed; 32]).public();
        let row = Row {
            one: node(1),
            many: vec![node(2), node(1), node(2)],
        };
        let bytes = postcard::to_allocvec(&row).unwrap();
        let plain = postcard::to_allocvec(&(row.one, &row.many)).unwrap();
        assert_eq!(bytes, plain);
        for _ in 0..2 {
            assert_eq!(postcard::from_bytes::<Row>(&bytes).unwrap(), row);
            let text = serde_json::to_string(&row).unwrap();
            assert_eq!(serde_json::from_str::<Row>(&text).unwrap(), row);
        }
        let broken = (0..=u8::MAX)
            .map(|byte| [byte; 32])
            .find(|bytes| NodeId::from_bytes(bytes).is_err())
            .unwrap();
        let bytes = postcard::to_allocvec(&(broken, Vec::<NodeId>::new())).unwrap();
        assert!(postcard::from_bytes::<Row>(&bytes).is_err());
    }

    #[test]
    fn topic_display_prefix() {
        let realm_id = RealmId::from_bytes([5u8; 32]);
        let topic = TopicId::realm(realm_id);
        let display = format!("{topic}");
        assert!(display.starts_with("r:"));
    }

    #[test]
    fn computes_xor_distance() {
        let a = [0xAA; 32];
        let b = [0x0F; 32];
        let dist = xor_distance_32(&a, &b);
        assert_eq!(dist, [0xA5; 32]);
    }
}
