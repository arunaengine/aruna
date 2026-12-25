//! Unit tests for the shared rate limits, local slots, leases and filesystem limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::limits::{LOCAL_PERMITS, TABLE_LIMIT, whole_seconds};
use crate::slots::SlotTable;
use crate::{LocalKey, LocalLease, LocalPermit, RateLimits, VfsLimits};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use proptest::collection::vec;
use proptest::prelude::*;
use proptest::test_runner::RngSeed;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;
use std::time::Instant;
use ulid::Ulid;

/// Peer addresses; the third is the IPv4-mapped spelling of the first. The properties pin that
/// today the two spellings hold separate budgets.
const ADDRESSES: [IpAddr; 3] = [
    IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)),
    IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 7)),
    IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0xcb00, 0x7107)),
];

/// Slot keys of [`slot_key`]: users, their query workers and addresses.
const KEYS: usize = 11;

#[test]
fn waits_round_up() {
    let waits = [(0, 1), (400, 1), (1_000, 1), (1_800, 2), (2_001, 3)];
    for (wait, seconds) in waits {
        let wait = std::time::Duration::from_millis(wait);
        assert_eq!(whole_seconds(wait), seconds, "{wait:?}");
    }
}

fn user(number: u128) -> UserId {
    UserId::local(Ulid::from(number), RealmId([1u8; 32]))
}

fn address(text: &str) -> IpAddr {
    IpAddr::from_str(text).expect("valid test address")
}

fn small_vfs(connections: usize, operations: usize, burst: u32) -> RateLimits {
    RateLimits::for_test(1).with_vfs_limits(VfsLimits {
        peer_connections: connections,
        principal_operations: operations,
        handshake_per_minute: 60,
        handshake_burst: burst,
    })
}

#[test]
fn limits_by_ip() {
    // The burst drains, the denial names a retry delay, other IPs still pass.
    let limits = RateLimits::for_test(3);
    let ip = address("203.0.113.7");
    for _ in 0..3 {
        assert!(limits.check_ip(ip).is_ok());
    }
    let retry_after = limits.check_ip(ip).expect_err("over budget");
    assert!(retry_after >= 1);
    assert!(limits.check_ip(address("203.0.113.8")).is_ok());
}

#[test]
fn limits_by_principal() {
    let limits = RateLimits::for_test(3);
    for _ in 0..3 {
        assert!(limits.check_principal(user(1)).is_ok());
    }
    assert!(limits.check_principal(user(1)).is_err());
    assert!(limits.check_principal(user(2)).is_ok());
}

#[test]
fn buckets_stay_independent() {
    // Draining the IP bucket must not spend the principal's, and vice versa.
    let limits = RateLimits::for_test(2);
    let ip = address("203.0.113.10");
    assert!(limits.check_ip(ip).is_ok());
    assert!(limits.check_ip(ip).is_ok());
    assert!(limits.check_ip(ip).is_err());
    assert!(limits.check_principal(user(1)).is_ok());
    assert!(limits.check_principal(user(1)).is_ok());
    assert!(limits.check_principal(user(1)).is_err());
}

#[test]
fn limits_share_opens() {
    // The address budget holds across links, and the link budget across addresses.
    let limits = RateLimits::default();
    let ip = address("203.0.113.20");
    let mut denied = false;
    for number in 0..64u128 {
        if limits.check_share_open(ip, Ulid::from(number)).is_err() {
            denied = true;
            break;
        }
    }
    assert!(denied, "one address cannot open links without bound");

    let link = Ulid::from(1_000u128);
    let mut denied = false;
    for number in 0..64u8 {
        let other = IpAddr::from([198, 51, 100, number]);
        if limits.check_share_open(other, link).is_err() {
            denied = true;
            break;
        }
    }
    assert!(denied, "one link cannot be opened without bound");
}

#[test]
fn limits_account_links() {
    let limits = RateLimits::default();
    let mut denied = false;
    for _ in 0..64 {
        if limits.check_account_link(user(5)).is_err() {
            denied = true;
            break;
        }
    }
    assert!(denied);
    assert!(limits.check_account_link(user(6)).is_ok());
}

#[test]
fn limits_local_user() {
    let limits = RateLimits::default();
    let key = LocalKey::User(user(1));
    let mut permits = Vec::new();
    for _ in 0..LOCAL_PERMITS {
        permits.push(limits.try_acquire_local(key).expect("local permit"));
    }
    assert!(limits.try_acquire_local(key).is_none());
    drop(permits.pop());
    assert!(limits.try_acquire_local(key).is_some());
    assert!(limits.try_acquire_local(LocalKey::User(user(2))).is_some());
}

#[test]
fn reclaims_local() {
    let limits = RateLimits::default();
    let mut permits = Vec::with_capacity(TABLE_LIMIT);
    for number in 0..TABLE_LIMIT as u128 {
        permits.push(
            limits
                .try_acquire_local(LocalKey::User(user(number)))
                .expect("table entry permit"),
        );
    }
    let extra = LocalKey::User(user(TABLE_LIMIT as u128));
    assert!(limits.try_acquire_local(extra).is_none());
    drop(permits);
    assert!(limits.try_acquire_local(extra).is_some());
}

#[test]
fn clone_keeps_lease() {
    let limits = RateLimits::default();
    let key = LocalKey::User(user(3));
    let mut permits = Vec::new();
    for _ in 0..LOCAL_PERMITS - 1 {
        permits.push(limits.try_acquire_local(key).expect("local permit"));
    }
    let lease = LocalLease::default();
    assert!(lease.hold(limits.try_acquire_local(key).expect("local permit")));
    let clone = lease.clone();
    drop(lease);
    assert!(limits.try_acquire_local(key).is_none());
    drop(clone);
    assert!(limits.try_acquire_local(key).is_some());
    drop(permits);
}

#[test]
fn replaces_lease() {
    let limits = RateLimits::default();
    let ip = LocalKey::Ip(address("203.0.113.11"));
    let user_key = LocalKey::User(user(4));
    let lease = LocalLease::default();
    assert!(lease.hold(limits.try_acquire_local(ip).expect("ip permit")));
    lease.replace(limits.try_acquire_local(user_key).expect("user permit"));
    assert!(limits.try_acquire_local(ip).is_some());

    let mut permits = Vec::new();
    for _ in 0..LOCAL_PERMITS - 1 {
        permits.push(limits.try_acquire_local(user_key).expect("user permit"));
    }
    assert!(limits.try_acquire_local(user_key).is_none());
    drop(lease);
    assert!(limits.try_acquire_local(user_key).is_some());
    drop(permits);
}

#[test]
fn limits_peer_handshakes() {
    let limits = small_vfs(4, 4, 2);
    let peer = address("192.0.2.1");
    assert!(limits.check_handshake(peer).is_ok());
    assert!(limits.check_handshake(peer).is_ok());
    let retry_after = limits.check_handshake(peer).expect_err("over budget");
    assert!(retry_after >= 1);
    assert!(limits.check_handshake(address("192.0.2.2")).is_ok());
    // Handshakes spend their own bucket, not the request bucket of the address.
    assert!(limits.check_ip(peer).is_ok());
}

#[test]
fn caps_peer_connections() {
    let limits = small_vfs(2, 4, 2);
    let peer = address("192.0.2.3");
    let first = limits.try_acquire_peer(peer).expect("first connection");
    let second = limits.try_acquire_peer(peer).expect("second connection");
    assert!(limits.try_acquire_peer(peer).is_none());
    assert!(limits.try_acquire_peer(address("192.0.2.4")).is_some());
    drop(first);
    let third = limits.try_acquire_peer(peer).expect("freed connection");
    drop((second, third));
    // Both slots are free again once every connection closes.
    let reopened = [limits.try_acquire_peer(peer), limits.try_acquire_peer(peer)];
    assert!(reopened.iter().all(Option::is_some));
}

#[test]
fn shares_principal_work() {
    // Two sessions of one user draw from one budget; a new session adds no allowance.
    let limits = small_vfs(8, 3, 2);
    let owner = user(7);
    let mut first_session = Vec::new();
    let mut second_session = Vec::new();
    first_session.push(limits.try_acquire_work(owner).expect("first operation"));
    second_session.push(limits.try_acquire_work(owner).expect("second operation"));
    first_session.push(limits.try_acquire_work(owner).expect("third operation"));
    assert!(limits.try_acquire_work(owner).is_none());
    assert!(limits.try_acquire_work(user(8)).is_some());
    drop(second_session);
    assert!(limits.try_acquire_work(owner).is_some());
    drop(first_session);
}

#[test]
fn floors_vfs_limits() {
    // Zero values floor at one slot and one handshake instead of refusing everything.
    let limits = small_vfs(0, 0, 0);
    let peer = address("192.0.2.5");
    let connection = limits.try_acquire_peer(peer).expect("one connection");
    assert!(limits.try_acquire_peer(peer).is_none());
    let operation = limits.try_acquire_work(user(9)).expect("one operation");
    assert!(limits.try_acquire_work(user(9)).is_none());
    assert!(limits.check_handshake(peer).is_ok());
    assert!(limits.check_handshake(peer).is_err());
    drop((connection, operation));
}

#[test]
fn huge_burst_admits() {
    // A burst too large for the limiter's nanosecond arithmetic must still admit, not overflow.
    let limits = RateLimits::new(1, u32::MAX, 1, u32::MAX).with_vfs_limits(VfsLimits {
        handshake_per_minute: 1,
        handshake_burst: u32::MAX,
        ..VfsLimits::default()
    });
    let peer = address("203.0.113.30");
    for _ in 0..64 {
        assert!(limits.check_ip(peer).is_ok());
        assert!(limits.check_principal(user(30)).is_ok());
        assert!(limits.check_handshake(peer).is_ok());
    }
}

proptest! {
    #![proptest_config(seeded(512))]

    // Under any order of takes, frees and lease moves a key never holds more than its capacity,
    // a fresh key is refused only by a full table, and every slot comes back exactly once.
    #[test]
    fn slots_return_once(calls in vec(call(), 1..64), capacity in 1usize..4, limit in 1usize..5) {
        let keys: Vec<LocalKey> = (0..KEYS).map(slot_key).collect();
        let table = SlotTable::shared(capacity, limit);
        let mut held: Vec<(LocalKey, LocalPermit)> = Vec::new();
        let mut leases = [LocalLease::default(), LocalLease::default()];
        let mut leased: [Vec<LocalKey>; 2] = [Vec::new(), Vec::new()];
        for call in calls {
            match call {
                Call::Take(index) => {
                    let key = keys[index];
                    let count = holders(key, &held, &leased);
                    let active = (keys.iter())
                        .filter(|&&other| holders(other, &held, &leased) > 0)
                        .count();
                    let permit = SlotTable::acquire(&table, key);
                    let expected = count < capacity && (count > 0 || active < limit);
                    prop_assert_eq!(permit.is_some(), expected, "{:?} holds {}", key, count);
                    held.extend(permit.map(|permit| (key, permit)));
                }
                Call::Close(lease) => {
                    leases[lease] = LocalLease::default();
                    leased[lease].clear();
                }
                Call::Free(_) | Call::Hold(..) | Call::Replace(..) if held.is_empty() => {}
                Call::Free(index) => drop(held.remove(index % held.len())),
                Call::Hold(index, lease) => {
                    let (key, permit) = held.remove(index % held.len());
                    let kept = leases[lease].hold(permit);
                    prop_assert_eq!(kept, leased[lease].len() < 2);
                    if kept {
                        leased[lease].push(key);
                    }
                }
                Call::Replace(index, lease) => {
                    let (key, permit) = held.remove(index % held.len());
                    leases[lease].replace(permit);
                    leased[lease] = vec![key];
                }
            }
        }
        drop(held);
        drop(leases);
        let mut retaken = Vec::new();
        for &key in &keys[..limit] {
            for _ in 0..capacity {
                let permit = SlotTable::acquire(&table, key);
                prop_assert!(permit.is_some(), "{:?} lost a slot", key);
                retaken.push(permit);
            }
        }
        let extra = SlotTable::acquire(&table, keys[limit]);
        prop_assert!(extra.is_none(), "the table holds more than {} keys", limit);
    }

    // Each bucket keeps its budget whatever others spend: its first charges up to the burst pass,
    // at most the burst plus elapsed refills pass, and a refusal waits at most one refill.
    #[test]
    fn budgets_stay_apart(
        charges in vec(charge(), 1..96),
        burst in 0u32..6,
        handshakes in 0u32..6,
    ) {
        let started = Instant::now();
        let vfs = VfsLimits {
            handshake_per_minute: 1,
            handshake_burst: handshakes,
            ..VfsLimits::default()
        };
        let limits = RateLimits::new(1, burst, 1, burst).with_vfs_limits(vfs);
        // Charges seen and passed per bucket name.
        let mut buckets: HashMap<String, (u32, u32)> = HashMap::new();
        for charge in charges {
            let (names, result, budget, interval) = match charge {
                Charge::Address(index) => {
                    let result = limits.check_ip(ADDRESSES[index]);
                    (vec![format!("ip {index}")], result, burst, 60)
                }
                Charge::Principal(index) => {
                    let result = limits.check_principal(principal(index));
                    (vec![format!("principal {index}")], result, burst, 60)
                }
                Charge::Handshake(index) => {
                    let result = limits.check_handshake(ADDRESSES[index]);
                    (vec![format!("handshake {index}")], result, handshakes, 60)
                }
                Charge::Link(index) => {
                    let result = limits.check_account_link(principal(index));
                    (vec![format!("account {index}")], result, 5, 10)
                }
                Charge::Share(address, link) => {
                    let names = vec![format!("share ip {address}"), format!("share link {link}")];
                    let fresh = names.iter().all(|name| !buckets.contains_key(name));
                    let share = Ulid::from(link as u128);
                    let result = limits.check_share_open(ADDRESSES[address], share);
                    prop_assert!(!fresh || result.is_ok(), "a fresh address and link were refused");
                    (names, result, 10, 2)
                }
            };
            let single = names.len() == 1;
            let budget = budget.max(1);
            let elapsed = started.elapsed().as_secs();
            for name in names {
                let bucket = buckets.entry(name).or_default();
                bucket.0 += 1;
                bucket.1 += u32::from(result.is_ok());
                let most = u64::from(budget) + elapsed / interval;
                prop_assert!(u64::from(bucket.1) <= most, "{} passes over {}", bucket.1, most);
                let least = bucket.0.min(budget);
                prop_assert!(!single || bucket.1 >= least, "{} passes under {}", bucket.1, least);
            }
            if let Err(retry) = result {
                let longest = interval + elapsed;
                prop_assert!((1..=longest).contains(&retry), "retry after {} s", retry);
            }
        }
    }

    // Any operator quota builds working limiters whose first charges up to the burst pass.
    #[test]
    fn quotas_never_overflow(
        per_minute in prop_oneof![0u32..16, any::<u32>()],
        burst in prop_oneof![0u32..16, any::<u32>(), (u32::MAX - 16)..=u32::MAX],
    ) {
        let vfs = VfsLimits {
            handshake_per_minute: per_minute,
            handshake_burst: burst,
            ..VfsLimits::default()
        };
        let limits = RateLimits::new(per_minute, burst, per_minute, burst).with_vfs_limits(vfs);
        for _ in 0..burst.clamp(1, 8) {
            prop_assert!(limits.check_ip(ADDRESSES[0]).is_ok());
            prop_assert!(limits.check_principal(principal(0)).is_ok());
            prop_assert!(limits.check_handshake(ADDRESSES[0]).is_ok());
        }
    }
}

/// One call on a slot table: take a key's slot, free a held permit, or move one into a lease.
#[derive(Clone, Debug)]
enum Call {
    Take(usize),
    Free(usize),
    Hold(usize, usize),
    Replace(usize, usize),
    Close(usize),
}

/// One charge against the shared rate limits, by index into the test keys.
#[derive(Clone, Debug)]
enum Charge {
    Address(usize),
    Principal(usize),
    Handshake(usize),
    Link(usize),
    Share(usize, usize),
}

/// A proptest configuration with a fixed seed that writes no regression files.
fn seeded(cases: u32) -> ProptestConfig {
    ProptestConfig {
        rng_seed: RngSeed::Fixed(0x5eed_ad31),
        failure_persistence: None,
        ..ProptestConfig::with_cases(cases)
    }
}

fn call() -> impl Strategy<Value = Call> {
    prop_oneof![
        4 => (0..KEYS).prop_map(Call::Take),
        2 => any::<usize>().prop_map(Call::Free),
        1 => (any::<usize>(), 0..2usize).prop_map(|(permit, lease)| Call::Hold(permit, lease)),
        1 => (any::<usize>(), 0..2usize).prop_map(|(permit, lease)| Call::Replace(permit, lease)),
        1 => (0..2usize).prop_map(Call::Close),
    ]
}

fn charge() -> impl Strategy<Value = Charge> {
    prop_oneof![
        (0..ADDRESSES.len()).prop_map(Charge::Address),
        (0..4usize).prop_map(Charge::Principal),
        (0..ADDRESSES.len()).prop_map(Charge::Handshake),
        (0..4usize).prop_map(Charge::Link),
        (0..ADDRESSES.len(), 0..3usize).prop_map(|(address, link)| Charge::Share(address, link)),
    ]
}

/// Principals that differ in their user, or only in their realm.
fn principal(index: usize) -> UserId {
    let realm = RealmId([1 + (index / 2) as u8; 32]);
    UserId::local(Ulid::from((index % 2) as u128 + 1), realm)
}

fn slot_key(index: usize) -> LocalKey {
    match index {
        0..4 => LocalKey::User(principal(index)),
        4..8 => LocalKey::Query(principal(index - 4)),
        _ => LocalKey::Ip(ADDRESSES[(index - 8) % ADDRESSES.len()]),
    }
}

/// How many slots of `key` the held permits and the leases take.
fn holders(key: LocalKey, held: &[(LocalKey, LocalPermit)], leased: &[Vec<LocalKey>]) -> usize {
    let free = held.iter().filter(|(owner, _)| *owner == key).count();
    free + leased
        .iter()
        .flatten()
        .filter(|owner| **owner == key)
        .count()
}
