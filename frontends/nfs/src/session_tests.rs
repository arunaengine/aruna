//! Tests of the session table: client records, CREATE_SESSION sequencing, slot replay rules,
//! negotiated limits and host-bound sessions.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::{IpAddr, Ipv4Addr};

use super::*;
use crate::backend::HostIdentity;
use crate::mock::seeded;
use proptest::collection::vec;
use proptest::prelude::*;

const LIMITS: ServerLimits = ServerLimits {
    max_request: 1 << 20,
    max_response: 1 << 20,
};
const SESSION: [u8; 16] = [7; 16];

fn host() -> Ulid {
    Ulid::from_parts(9, 1)
}

fn principal() -> RpcPrincipal {
    RpcPrincipal::Sys { uid: 0, gid: 0 }
}

fn sender(principal: &RpcPrincipal, connection: u64) -> Sender<'_> {
    Sender {
        host_id: host(),
        connection,
        principal,
    }
}

fn proposal() -> ChannelAttributes {
    ChannelAttributes {
        header_pad: 0,
        max_request: 1 << 20,
        max_response: 1 << 20,
        max_cached: 8192,
        max_operations: 16,
        max_requests: 4,
    }
}

fn create(client_id: u64, sequence: u32) -> CreateRequest {
    CreateRequest {
        client_id,
        sequence,
        session_id: SESSION,
        fore: proposal(),
        back: proposal(),
        limits: LIMITS,
    }
}

/// A table with one confirmed client and its session `SESSION`.
fn opened(now: Instant) -> (SessionTable, u64) {
    let mut table = SessionTable::new(1);
    let caller = principal();
    let exchange = table
        .exchange(
            sender(&caller, 1),
            Bytes::from_static(b"owner"),
            [1; 8],
            now,
        )
        .expect("exchange");
    table
        .create_session(
            sender(&caller, 1),
            create(exchange.client_id, exchange.sequence),
            now,
        )
        .expect("create");
    (table, exchange.client_id)
}

fn slot(sequence: u32, digest: u8) -> SlotRequest {
    SlotRequest {
        session: SESSION,
        slot: 0,
        sequence,
        highest: 0,
        digest: [digest; 32],
        shape: RequestShape {
            size: 100,
            operations: 2,
        },
    }
}

fn grant() -> ReplayGrant {
    ReplayGrant {
        host: HostIdentity {
            host_id: host(),
            owner: crate::mock::user(),
            fingerprint: None,
        },
        peer: IpAddr::V4(Ipv4Addr::LOCALHOST),
        principal: principal(),
        mounts: Vec::new(),
        checks: Vec::new(),
    }
}

/// A session id that differs for every `number`.
fn session(number: usize) -> [u8; 16] {
    let mut id = [1; 16];
    id[..8].copy_from_slice(&(number as u64).to_be_bytes());
    id
}

fn owner(number: usize) -> Bytes {
    Bytes::from(format!("owner {number}"))
}

// New, retried, falsely retried, misordered and uncached requests on one slot.
#[tokio::test]
async fn slot_sequencing_rules() {
    let now = Instant::now();
    let (mut table, _) = opened(now);
    let caller = principal();
    assert!(matches!(
        table.begin(sender(&caller, 1), slot(1, 1), now),
        SlotDecision::Execute { .. }
    ));
    let cached = SlotReply::Cached {
        digest: [1; 32],
        bytes: Bytes::from_static(b"reply"),
        grant: Box::new(grant()),
    };
    table.finish(&SESSION, 0, cached);
    match table.begin(sender(&caller, 1), slot(1, 1), now) {
        SlotDecision::Replay { bytes, .. } => assert_eq!(&bytes[..], b"reply"),
        other => panic!("a retry replays, got {other:?}"),
    }
    let decision = table.begin(sender(&caller, 1), slot(1, 2), now);
    assert!(matches!(decision, SlotDecision::Fail(NfsStat4::FalseRetry)));
    let decision = table.begin(sender(&caller, 1), slot(3, 3), now);
    assert!(matches!(
        decision,
        SlotDecision::Fail(NfsStat4::SequenceMisordered)
    ));
    assert!(matches!(
        table.begin(sender(&caller, 1), slot(2, 4), now),
        SlotDecision::Execute { .. }
    ));
    let decision = table.begin(sender(&caller, 1), slot(2, 4), now);
    assert!(
        matches!(decision, SlotDecision::Fail(NfsStat4::Delay)),
        "a busy slot"
    );
    table.finish(&SESSION, 0, SlotReply::Uncached { digest: [4; 32] });
    let decision = table.begin(sender(&caller, 1), slot(2, 4), now);
    assert!(matches!(decision, SlotDecision::Uncached { .. }));
}

#[tokio::test]
async fn create_session_replays() {
    let now = Instant::now();
    let mut table = SessionTable::new(1);
    let caller = principal();
    let exchange = table
        .exchange(
            sender(&caller, 1),
            Bytes::from_static(b"owner"),
            [1; 8],
            now,
        )
        .expect("exchange");
    assert!(!exchange.confirmed);
    let (first, _) = table
        .create_session(sender(&caller, 1), create(exchange.client_id, 1), now)
        .expect("create");
    let (again, _) = table
        .create_session(sender(&caller, 1), create(exchange.client_id, 1), now)
        .expect("replay");
    assert_eq!(first, again);
    assert_eq!(first.fore.max_requests, 4);
    assert_eq!(first.back.max_requests, 1);
    let misordered = table.create_session(sender(&caller, 1), create(exchange.client_id, 5), now);
    assert_eq!(misordered.unwrap_err(), NfsStat4::SequenceMisordered);
    let confirmed = table
        .exchange(
            sender(&caller, 1),
            Bytes::from_static(b"owner"),
            [1; 8],
            now,
        )
        .expect("exchange");
    assert!(confirmed.confirmed);
    assert_eq!(confirmed.client_id, exchange.client_id);
}

// Sessions belong to one enrolled host; another host neither uses nor binds them.
#[tokio::test]
async fn sessions_host_bound() {
    let now = Instant::now();
    let (mut table, _) = opened(now);
    let caller = principal();
    let stranger = Sender {
        host_id: Ulid::from_parts(9, 2),
        connection: 5,
        principal: &caller,
    };
    assert!(matches!(
        table.begin(stranger, slot(1, 1), now),
        SlotDecision::Fail(NfsStat4::BadSession)
    ));
    assert_eq!(table.bind(stranger, &SESSION), Err(NfsStat4::BadSession));
    assert_eq!(
        table.destroy_session(stranger, &SESSION),
        Err(NfsStat4::BadSession)
    );
    assert_eq!(table.bind(sender(&caller, 2), &SESSION), Ok(()));
}

#[tokio::test]
async fn limits_checked_first() {
    let now = Instant::now();
    let (mut table, _) = opened(now);
    let caller = principal();
    let mut large = slot(1, 1);
    large.shape.size = 2 << 20;
    let decision = table.begin(sender(&caller, 1), large, now);
    assert!(matches!(
        decision,
        SlotDecision::Fail(NfsStat4::RequestTooBig)
    ));
    let mut long = slot(1, 1);
    long.shape.operations = 17;
    let decision = table.begin(sender(&caller, 1), long, now);
    assert!(matches!(
        decision,
        SlotDecision::Fail(NfsStat4::TooManyOperations)
    ));
    let mut outside = slot(1, 1);
    outside.slot = 4;
    outside.highest = 4;
    let decision = table.begin(sender(&caller, 1), outside, now);
    assert!(matches!(decision, SlotDecision::Fail(NfsStat4::BadSlot)));
}

// A restarted server knows neither the old session nor the old client.
#[tokio::test]
async fn restart_forgets_sessions() {
    let now = Instant::now();
    let (_, client_id) = opened(now);
    let mut restarted = SessionTable::new(2);
    let caller = principal();
    assert!(matches!(
        restarted.begin(sender(&caller, 1), slot(1, 1), now),
        SlotDecision::Fail(NfsStat4::BadSession)
    ));
    let stale = restarted.create_session(sender(&caller, 1), create(client_id, 2), now);
    assert_eq!(stale.unwrap_err(), NfsStat4::StaleClient);
}

#[tokio::test]
async fn destroy_client_waits() {
    let now = Instant::now();
    let (mut table, client_id) = opened(now);
    let caller = principal();
    assert_eq!(
        table.destroy_client(sender(&caller, 1), client_id),
        Err(NfsStat4::ClientBusy)
    );
    table
        .destroy_session(sender(&caller, 1), &SESSION)
        .expect("destroy session");
    assert_eq!(table.destroy_client(sender(&caller, 1), client_id), Ok(()));
    assert!(table.client(client_id).is_none());
    assert_eq!(
        table.reclaim_complete(client_id),
        Err(NfsStat4::StaleClient)
    );
}

// Lease expiry depends only on the injected time.
#[tokio::test]
async fn lease_expiry_listed() {
    let now = Instant::now();
    let (mut table, client_id) = opened(now);
    let lease = Duration::from_secs(90);
    assert!(table.expired(now + lease, lease).is_empty());
    assert_eq!(table.expired(now + lease * 2, lease), vec![client_id]);
    assert_eq!(
        table.forget_idle(now + lease * 9, lease * 8),
        vec![client_id]
    );
    assert!(table.client(client_id).is_none());
}

// Server limits below the 1024-byte floor cap the channel instead of panicking the clamp.
#[test]
fn small_limits_capped() {
    let channel = ChannelAttributes::negotiate(&proposal(), 512, 100);
    assert_eq!((channel.max_request, channel.max_response), (512, 100));
    let channel = ChannelAttributes::negotiate(&proposal(), 1024, 1 << 20);
    assert_eq!((channel.max_request, channel.max_response), (1024, 1 << 20));
}

// One-slot sessions that reserve 64 KiB each fill CACHE_BUDGET exactly at 1,024 sessions; the
// next one drops only the oldest session of the host.
#[tokio::test]
async fn budget_drops_oldest() {
    let now = Instant::now();
    let mut table = SessionTable::new(1);
    let caller = principal();
    let exchange = table
        .exchange(sender(&caller, 1), owner(0), [1; 8], now)
        .expect("exchange");
    let charge = 64 * 1024;
    let fore = ChannelAttributes {
        max_requests: 1,
        max_cached: (charge - size_of::<Session>() - size_of::<Slot>()) as u32,
        ..proposal()
    };
    let count = CACHE_BUDGET / charge;
    for number in 0..=count {
        let request = CreateRequest {
            sequence: exchange.sequence + number as u32,
            session_id: session(number),
            fore,
            ..create(exchange.client_id, 0)
        };
        let (created, _) = table
            .create_session(sender(&caller, 1), request, now)
            .expect("create");
        assert_eq!(reservation(&created.fore), charge);
        if number + 1 == count {
            let oldest = table.bind(sender(&caller, 1), &session(0));
            assert_eq!(
                oldest,
                Ok(()),
                "a budget filled exactly keeps every session"
            );
        }
    }
    let oldest = table.bind(sender(&caller, 1), &session(0));
    assert_eq!(oldest, Err(NfsStat4::BadSession));
    for number in 1..=count {
        let kept = table.bind(sender(&caller, 1), &session(number));
        assert_eq!(kept, Ok(()), "session {number}");
    }
}

/// CREATE_SESSION of `session(number)` for `client_id` with the fore channel `fore`.
fn create_numbered(
    client_id: u64,
    sequence: u32,
    number: usize,
    fore: ChannelAttributes,
) -> CreateRequest {
    CreateRequest {
        sequence,
        session_id: session(number),
        fore,
        ..create(client_id, 0)
    }
}

/// Starts the first request on slot 0 of `session(number)`.
fn first_request(table: &mut SessionTable, number: usize, now: Instant) -> SlotDecision {
    let caller = principal();
    let request = SlotRequest {
        session: session(number),
        ..slot(1, 1)
    };
    table.begin(sender(&caller, 1), request, now)
}

// Sessions that run a request or keep the reply of their last one stay when the budget fills:
// a never-used session goes first, then a new session gets fewer slots, and when not one slot
// fits CREATE_SESSION answers DELAY and confirms nothing.
#[tokio::test]
async fn budget_keeps_replies() {
    let now = Instant::now();
    let mut table = SessionTable::new(1);
    let caller = principal();
    let exchange = table
        .exchange(sender(&caller, 1), owner(0), [1; 8], now)
        .expect("exchange");
    let client_id = exchange.client_id;
    let charge = 64 * 1024;
    let fore = ChannelAttributes {
        max_requests: 1,
        max_cached: (charge - size_of::<Session>() - size_of::<Slot>()) as u32,
        ..proposal()
    };
    let count = CACHE_BUDGET / charge;
    let mut sequence = exchange.sequence;
    // Session 0 keeps running, session 1 stays unused and every other one keeps a reply.
    for number in 0..count - 1 {
        let request = create_numbered(client_id, sequence, number, fore);
        table
            .create_session(sender(&caller, 1), request, now)
            .expect("create");
        sequence += 1;
        if number == 1 {
            continue;
        }
        let started = first_request(&mut table, number, now);
        assert!(matches!(started, SlotDecision::Execute { .. }));
        let reply = match number {
            0 => continue,
            2 => SlotReply::Cached {
                digest: [1; 32],
                bytes: Bytes::from_static(b"cached"),
                grant: Box::new(grant()),
            },
            _ => SlotReply::Uncached { digest: [1; 32] },
        };
        table.finish(&session(number), 0, reply);
    }
    let wide = ChannelAttributes {
        max_requests: 4,
        ..fore
    };
    let request = create_numbered(client_id, sequence, count - 1, wide);
    let (created, _) = table
        .create_session(sender(&caller, 1), request, now)
        .expect("fewer slots");
    sequence += 1;
    assert_eq!(created.fore.max_requests, 2);
    let unused = table.bind(sender(&caller, 1), &session(1));
    assert_eq!(unused, Err(NfsStat4::BadSession), "unused, so dropped");
    for number in (0..count).filter(|number| *number != 1) {
        let kept = table.bind(sender(&caller, 1), &session(number));
        assert_eq!(kept, Ok(()), "session {number}");
    }
    let started = first_request(&mut table, count - 1, now);
    assert!(matches!(started, SlotDecision::Execute { .. }));
    let reply = SlotReply::Uncached { digest: [1; 32] };
    table.finish(&session(count - 1), 0, reply);
    let request = create_numbered(client_id, sequence, count, fore);
    let refused = table.create_session(sender(&caller, 1), request, now);
    assert_eq!(refused.unwrap_err(), NfsStat4::Delay);
    let client = table.client(client_id).expect("the client stays");
    assert_eq!(client.sequence, sequence, "nothing confirmed");
    let running = SlotReply::Cached {
        digest: [1; 32],
        bytes: Bytes::from_static(b"running"),
        grant: Box::new(grant()),
    };
    table.finish(&session(0), 0, running);
    for (number, expected) in [(0, &b"running"[..]), (2, &b"cached"[..])] {
        match first_request(&mut table, number, now) {
            SlotDecision::Replay { bytes, .. } => assert_eq!(&bytes[..], expected),
            other => panic!("session {number} replays, got {other:?}"),
        }
    }
    let retried = first_request(&mut table, 3, now);
    assert!(matches!(retried, SlotDecision::Uncached { .. }));
    let destroyed = table.destroy_session(sender(&caller, 1), &session(3));
    assert_eq!(destroyed, Ok(()));
    let request = create_numbered(client_id, sequence, count, fore);
    let (created, _) = table
        .create_session(sender(&caller, 1), request, now)
        .expect("room after a destroy");
    assert_eq!(created.fore.max_requests, 1);
}

// A session whose CREATE_SESSION reply its client lost stays when another client of the host needs
// room: that client waits with DELAY, and the retried CREATE_SESSION names a session that works.
#[tokio::test]
async fn budget_keeps_created() {
    let now = Instant::now();
    let mut table = SessionTable::new(1);
    let caller = principal();
    let first = table
        .exchange(sender(&caller, 1), owner(0), [1; 8], now)
        .expect("exchange");
    let second = table
        .exchange(sender(&caller, 1), owner(1), [1; 8], now)
        .expect("exchange");
    let charge = 64 * 1024;
    let fore = ChannelAttributes {
        max_requests: 1,
        max_cached: (charge - size_of::<Session>() - size_of::<Slot>()) as u32,
        ..proposal()
    };
    let count = CACHE_BUDGET / charge;
    let mut sequence = first.sequence;
    // Every session but the last keeps a reply; the reply of the last CREATE_SESSION was lost.
    for number in 0..count {
        let request = create_numbered(first.client_id, sequence, number, fore);
        table
            .create_session(sender(&caller, 1), request, now)
            .expect("create");
        sequence += 1;
        if number + 1 < count {
            let started = first_request(&mut table, number, now);
            assert!(matches!(started, SlotDecision::Execute { .. }));
            let reply = SlotReply::Uncached { digest: [1; 32] };
            table.finish(&session(number), 0, reply);
        }
    }
    let request = create_numbered(second.client_id, second.sequence, count, fore);
    let refused = table.create_session(sender(&caller, 1), request, now);
    assert_eq!(refused.unwrap_err(), NfsStat4::Delay);
    let request = create_numbered(first.client_id, sequence - 1, count - 1, fore);
    let (created, _) = table
        .create_session(sender(&caller, 1), request, now)
        .expect("replay");
    assert_eq!(created.session_id, session(count - 1));
    let started = first_request(&mut table, count - 1, now);
    assert!(
        matches!(started, SlotDecision::Execute { .. }),
        "the replayed session exists"
    );
}

// A client whose repeated EXCHANGE_ID and CREATE_SESSION keep failing at a full budget renews
// nothing: its idle sessions go after the idle limit, and the next retry gets a session.
#[tokio::test]
async fn setup_retries_expire() {
    let now = Instant::now();
    let lease = Duration::from_secs(90);
    let mut table = SessionTable::new(1);
    let caller = principal();
    let exchange = table
        .exchange(sender(&caller, 1), owner(0), [1; 8], now)
        .expect("exchange");
    let client_id = exchange.client_id;
    let charge = 64 * 1024;
    let fore = ChannelAttributes {
        max_requests: 1,
        max_cached: (charge - size_of::<Session>() - size_of::<Slot>()) as u32,
        ..proposal()
    };
    let count = CACHE_BUDGET / charge;
    let mut sequence = exchange.sequence;
    // Every session keeps a reply, so none can go to make room.
    for number in 0..count {
        let request = create_numbered(client_id, sequence, number, fore);
        table
            .create_session(sender(&caller, 1), request, now)
            .expect("create");
        sequence += 1;
        let started = first_request(&mut table, number, now);
        assert!(matches!(started, SlotDecision::Execute { .. }));
        let reply = SlotReply::Uncached { digest: [1; 32] };
        table.finish(&session(number), 0, reply);
    }
    for leases in 1..=8 {
        let at = now + lease * leases;
        let again = table
            .exchange(sender(&caller, 1), owner(0), [1; 8], at)
            .expect("exchange");
        assert_eq!((again.client_id, again.confirmed), (client_id, true));
        let request = create_numbered(client_id, sequence, count, fore);
        let refused = table.create_session(sender(&caller, 1), request, at);
        assert_eq!(refused.unwrap_err(), NfsStat4::Delay);
        assert!(table.forget_idle(at, lease * 8).is_empty());
    }
    let later = now + lease * 9;
    assert_eq!(
        table.forget_idle(later, lease * 8),
        vec![client_id],
        "the retries renewed nothing"
    );
    let fresh = table
        .exchange(sender(&caller, 1), owner(0), [1; 8], later)
        .expect("exchange");
    assert!(!fresh.confirmed);
    let request = create_numbered(fresh.client_id, fresh.sequence, count, fore);
    let (created, _) = table
        .create_session(sender(&caller, 1), request, later)
        .expect("the retry gets a session");
    assert_eq!(created.fore.max_requests, 1);
}

// A host holds CLIENT_LIMIT client records. One more drops its oldest unconfirmed record, and
// once every record is confirmed a new owner waits with DELAY while a known one is served.
#[tokio::test]
async fn clients_capped() {
    let now = Instant::now();
    let mut table = SessionTable::new(1);
    let caller = principal();
    let mut records = Vec::new();
    for number in 0..=CLIENT_LIMIT {
        let exchange = table
            .exchange(sender(&caller, 1), owner(number), [1; 8], now)
            .expect("room for a record");
        records.push((exchange.client_id, exchange.sequence));
    }
    assert!(
        table.client(records[0].0).is_none(),
        "the oldest record left"
    );
    assert!(table.client(records[1].0).is_some());
    for (number, &(client_id, sequence)) in records.iter().enumerate().skip(1) {
        let request = CreateRequest {
            session_id: session(number),
            ..create(client_id, sequence)
        };
        table
            .create_session(sender(&caller, 1), request, now)
            .expect("confirm");
    }
    let refused = table.exchange(sender(&caller, 1), owner(CLIENT_LIMIT + 1), [1; 8], now);
    assert_eq!(refused.unwrap_err(), NfsStat4::Delay);
    let known = table
        .exchange(sender(&caller, 1), owner(1), [1; 8], now)
        .expect("a known record");
    assert_eq!((known.client_id, known.confirmed), (records[1].0, true));
    let stranger = Sender {
        host_id: Ulid::from_parts(9, 2),
        connection: 5,
        principal: &caller,
    };
    let elsewhere = table.exchange(stranger, owner(0), [1; 8], now);
    assert!(elsewhere.is_ok(), "another host has its own limit");
}

fn proposed() -> impl Strategy<Value = ChannelAttributes> {
    let edge = || prop_oneof![0u32..80, (u32::MAX - 8)..=u32::MAX, any::<u32>()];
    (edge(), edge(), edge(), edge(), edge(), edge()).prop_map(
        |(header_pad, max_request, max_response, max_cached, max_operations, max_requests)| {
            ChannelAttributes {
                header_pad,
                max_request,
                max_response,
                max_cached,
                max_operations,
                max_requests,
            }
        },
    )
}

proptest! {
    #![proptest_config(seeded(512))]

    // Any proposed channel attributes negotiate inside the server limits, so the slot table
    // a session allocates never exceeds SLOT_LIMIT.
    #[test]
    fn channels_within_limits(
        proposal in proposed(),
        max_request in prop_oneof![0u32..2048, any::<u32>()],
        max_response in prop_oneof![0u32..2048, any::<u32>()],
    ) {
        let channel = ChannelAttributes::negotiate(&proposal, max_request, max_response);
        prop_assert_eq!(channel.header_pad, 0);
        prop_assert!((1024.min(max_request)..=max_request).contains(&channel.max_request));
        prop_assert!((1024.min(max_response)..=max_response).contains(&channel.max_response));
        prop_assert!(channel.max_cached <= CACHED_LIMIT);
        prop_assert!((2..=OPERATION_LIMIT).contains(&channel.max_operations));
        prop_assert!((1..=SLOT_LIMIT).contains(&channel.max_requests));
    }

    // SEQUENCE with any slot, sequence id, highest slot and shape decides without a panic,
    // and runs a request only inside the slot table and the negotiated shape.
    #[test]
    fn sequence_any_slot(
        requests in vec(
            (prop_oneof![0u32..6, any::<u32>()], prop_oneof![0u32..4, any::<u32>()], 0u32..6),
            1..16,
        ),
        operations in 0usize..40,
    ) {
        let now = Instant::now();
        let (mut table, _) = opened(now);
        let caller = principal();
        for (slot_id, sequence, highest) in requests {
            let request = SlotRequest {
                slot: slot_id,
                sequence,
                highest,
                shape: RequestShape { size: 100, operations },
                ..slot(sequence, 1)
            };
            let decision = table.begin(sender(&caller, 1), request, now);
            if let SlotDecision::Execute { fore, .. } = decision {
                prop_assert!(slot_id < fore.max_requests && slot_id <= highest);
                prop_assert!(operations <= fore.max_operations as usize);
                table.finish(&SESSION, slot_id, SlotReply::Empty);
            }
        }
    }

    // Up to fifteen clients of one host that keep one session each never lose one to the
    // budget, whatever channels they propose and however often they replace their session.
    #[test]
    fn budget_keeps_clients(steps in vec((0usize..15, proposed()), 1..48)) {
        let full = ChannelAttributes {
            max_cached: CACHED_LIMIT,
            max_requests: SLOT_LIMIT,
            ..proposal()
        };
        prop_assert!(15 * reservation(&full) <= CACHE_BUDGET);
        let now = Instant::now();
        let mut table = SessionTable::new(1);
        let caller = principal();
        let mut clients: Vec<(u64, u32, Option<[u8; 16]>)> = (0..15)
            .map(|number| {
                let exchange = table
                    .exchange(sender(&caller, 1), owner(number), [1; 8], now)
                    .expect("exchange");
                (exchange.client_id, exchange.sequence, None)
            })
            .collect();
        for (index, (client, channel)) in steps.into_iter().enumerate() {
            let (client_id, sequence, old) = clients[client];
            if let Some(old) = old {
                prop_assert_eq!(table.destroy_session(sender(&caller, 1), &old), Ok(()));
            }
            let request = CreateRequest {
                client_id,
                sequence,
                session_id: session(index),
                fore: channel,
                back: channel,
                limits: LIMITS,
            };
            let created = table.create_session(sender(&caller, 1), request, now);
            prop_assert!(created.is_ok(), "client {} was refused", client);
            clients[client] = (client_id, sequence.wrapping_add(1), Some(session(index)));
            for live in clients.iter().filter_map(|(_, _, live)| *live) {
                prop_assert_eq!(table.bind(sender(&caller, 1), &live), Ok(()));
            }
        }
    }

    // Fewer than CLIENT_LIMIT clients of one host that confirm each record before their next
    // EXCHANGE_ID are never refused, restarts with a new verifier included.
    #[test]
    fn clients_keep_room(steps in vec((0..CLIENT_LIMIT - 1, any::<bool>()), 1..64)) {
        let now = Instant::now();
        let mut table = SessionTable::new(1);
        let caller = principal();
        let mut verifiers = [0u8; CLIENT_LIMIT - 1];
        for (index, (number, restart)) in steps.into_iter().enumerate() {
            verifiers[number] += u8::from(restart);
            let verifier = [verifiers[number]; 8];
            let exchange = table.exchange(sender(&caller, 1), owner(number), verifier, now);
            prop_assert!(exchange.is_ok(), "client {} was refused", number);
            let exchange = exchange.expect("checked above");
            if !exchange.confirmed {
                let request = CreateRequest {
                    session_id: session(index),
                    ..create(exchange.client_id, exchange.sequence)
                };
                prop_assert!(table.create_session(sender(&caller, 1), request, now).is_ok());
            }
        }
    }
}
