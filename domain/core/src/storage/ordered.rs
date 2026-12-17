//! Writes hash maps and sets of stored rows in ascending order, so equal rows encode alike.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde::{Serialize, Serializer};

/// Writes a map with its entries in ascending key order.
pub fn map<K: Ord + Serialize, V: Serialize, S: Serializer>(
    map: &HashMap<K, V>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_map(map.iter().collect::<BTreeMap<_, _>>())
}

/// Writes a set with its items in ascending order.
pub fn set<T: Ord + Serialize, S: Serializer>(
    set: &HashSet<T>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(set.iter().collect::<BTreeSet<_>>())
}

/// Writes a map of sets with its keys and the items of each set in ascending order.
pub fn map_of_sets<K: Ord + Serialize, T: Ord + Serialize, S: Serializer>(
    map: &HashMap<K, HashSet<T>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let sets = map
        .iter()
        .map(|(key, set)| (key, set.iter().collect::<BTreeSet<_>>()));
    serializer.collect_map(sets.collect::<BTreeMap<_, _>>())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
    use std::fmt::Debug;

    use serde::de::DeserializeOwned;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Map(#[serde(serialize_with = "super::map")] HashMap<u32, u32>);

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Set(#[serde(serialize_with = "super::set")] HashSet<u32>);

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Nested(#[serde(serialize_with = "super::map_of_sets")] HashMap<u32, HashSet<u32>>);

    #[test]
    fn map_sorts_keys() {
        let forward = Map((0..64).map(|key| (key, key + 1)).collect());
        let backward = Map((0..64).rev().map(|key| (key, key + 1)).collect());
        let plain: BTreeMap<u32, u32> = (0..64).map(|key| (key, key + 1)).collect();
        assert_sorted(forward, backward, plain);
    }

    #[test]
    fn set_sorts_items() {
        let forward = Set((0..64).collect());
        let backward = Set((0..64).rev().collect());
        assert_sorted(forward, backward, (0..64).collect::<BTreeSet<u32>>());
    }

    #[test]
    fn nested_sorts_both() {
        let forward = Nested((0..16).map(|key| (key, (0..16).collect())).collect());
        let reversed = (0..16).rev().map(|key| (key, (0..16).rev().collect()));
        let backward = Nested(reversed.collect());
        let plain: BTreeMap<u32, BTreeSet<u32>> =
            (0..16).map(|key| (key, (0..16).collect())).collect();
        assert_sorted(forward, backward, plain);
    }

    /// Both values encode to the bytes of the plain ordered value and decode back unchanged.
    fn assert_sorted<T, P>(forward: T, backward: T, plain: P)
    where
        T: Serialize + DeserializeOwned + PartialEq + Debug,
        P: Serialize,
    {
        let bytes = postcard::to_allocvec(&forward).unwrap();
        assert_eq!(bytes, postcard::to_allocvec(&backward).unwrap());
        assert_eq!(bytes, postcard::to_allocvec(&plain).unwrap());
        assert_eq!(postcard::from_bytes::<T>(&bytes).unwrap(), forward);
    }
}
