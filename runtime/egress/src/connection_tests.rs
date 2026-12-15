//! Property tests of the connection screen: every spelling of an address gets the decision of
//! the special-purpose registry, and the fixture and deny seams change only what they name.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use aruna_core::egress::{EgressError, EgressPolicy, normalize};
use proptest::collection::vec;
use proptest::prelude::*;
use proptest::sample::select;
use proptest::test_runner::RngSeed;

use super::screened;

/// IPv4 ranges no tenant may reach, written from the IANA special-purpose registry: this
/// network, private, shared, loopback, link-local, protocol, documentation, relay, benchmark,
/// multicast, reserved and broadcast, and the Azure platform address.
const V4_RANGES: [([u8; 4], u8); 17] = [
    ([0, 0, 0, 0], 8),
    ([10, 0, 0, 0], 8),
    ([100, 64, 0, 0], 10),
    ([127, 0, 0, 0], 8),
    ([168, 63, 129, 16], 32),
    ([169, 254, 0, 0], 16),
    ([172, 16, 0, 0], 12),
    ([192, 0, 0, 0], 24),
    ([192, 0, 2, 0], 24),
    ([192, 88, 99, 0], 24),
    ([192, 168, 0, 0], 16),
    ([198, 18, 0, 0], 15),
    ([198, 51, 100, 0], 24),
    ([203, 0, 113, 0], 24),
    ([224, 0, 0, 0], 4),
    ([240, 0, 0, 0], 4),
    ([255, 255, 255, 255], 32),
];

/// Cloud metadata endpoints of AWS, ECS, Alibaba and Oracle.
const METADATA: [[u8; 4]; 4] = [
    [169, 254, 169, 254],
    [169, 254, 170, 2],
    [100, 100, 100, 200],
    [192, 0, 0, 192],
];

/// IPv6 ranges refused whole: the compatible block with unspecified and loopback, local NAT64,
/// discard, dummy, protocol assignments, documentation, 6to4, SRv6, unique and link local.
const V6_RANGES: [(Ipv6Addr, u8); 13] = [
    (Ipv6Addr::UNSPECIFIED, 96),
    (Ipv6Addr::new(0x64, 0xff9b, 1, 0, 0, 0, 0, 0), 48),
    (Ipv6Addr::new(0x100, 0, 0, 0, 0, 0, 0, 0), 64),
    (Ipv6Addr::new(0x100, 0, 0, 1, 0, 0, 0, 0), 64),
    (Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 0), 23),
    (Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0), 32),
    (Ipv6Addr::new(0x2002, 0, 0, 0, 0, 0, 0, 0), 16),
    (Ipv6Addr::new(0x3fff, 0, 0, 0, 0, 0, 0, 0), 20),
    (Ipv6Addr::new(0x5f00, 0, 0, 0, 0, 0, 0, 0), 16),
    (Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 0), 7),
    (Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 0), 10),
    (Ipv6Addr::new(0xfec0, 0, 0, 0, 0, 0, 0, 0), 10),
    (Ipv6Addr::new(0xff00, 0, 0, 0, 0, 0, 0, 0), 8),
];

/// The globally reachable assignments inside `2001::/23`.
const V6_REACHABLE: [(Ipv6Addr, u8); 7] = [
    (Ipv6Addr::new(0x2001, 1, 0, 0, 0, 0, 0, 1), 128),
    (Ipv6Addr::new(0x2001, 1, 0, 0, 0, 0, 0, 2), 128),
    (Ipv6Addr::new(0x2001, 1, 0, 0, 0, 0, 0, 3), 128),
    (Ipv6Addr::new(0x2001, 3, 0, 0, 0, 0, 0, 0), 32),
    (Ipv6Addr::new(0x2001, 4, 0x112, 0, 0, 0, 0, 0), 48),
    (Ipv6Addr::new(0x2001, 0x20, 0, 0, 0, 0, 0, 0), 28),
    (Ipv6Addr::new(0x2001, 0x30, 0, 0, 0, 0, 0, 0), 28),
];

/// Prefixes that carry an IPv4 address in their last 32 bits and take its decision.
const MAPPED: (Ipv6Addr, u8) = (Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0, 0), 96);
const NAT64: (Ipv6Addr, u8) = (Ipv6Addr::new(0x64, 0xff9b, 0, 0, 0, 0, 0, 0), 96);

const SCHEMES: [&str; 4] = ["http", "https", "HTTP", "hTtPs"];
const USERS: [&str; 4] = ["", "user@", "user:secret@", "public.example@"];
const PORTS: [&str; 4] = ["", ":80", ":8443", ":0"];
const TAILS: [&str; 6] = [
    "",
    "/",
    "/a?b#c",
    "#@public.example/",
    "?@public.example/",
    "\\@public.example/",
];

/// Labels of names that look numeric, encoded or internationalized.
const LABELS: [&str; 18] = [
    "a",
    "example",
    "xn--bcher-kva",
    "bücher",
    "ＡＢ",
    "0x7f",
    "0177",
    "127",
    "1",
    "0",
    "%61",
    "%31",
    "１２７",
    "x1",
    "localhost",
    "0x",
    "ff",
    "1e3",
];

/// A proptest configuration with a fixed seed that writes no regression files.
pub(crate) fn seeded(cases: u32) -> ProptestConfig {
    ProptestConfig {
        rng_seed: RngSeed::Fixed(0x5eed_e9e5),
        failure_persistence: None,
        ..ProptestConfig::with_cases(cases)
    }
}

/// Any address of either family, weighted toward forbidden ranges and their bounds. Every
/// address it yields is one [`decision`] judges.
pub(crate) fn ip_address() -> impl Strategy<Value = IpAddr> {
    prop_oneof![
        v4_address().prop_map(IpAddr::V4),
        v6_address().prop_map(IpAddr::V6),
    ]
}

/// What the strict screen must answer for `address`; `None` for unassigned IPv6 space outside
/// `2000::/3`, which the registry does not judge.
pub(crate) fn decision(address: IpAddr) -> Option<Result<(), EgressError>> {
    let blocked = match address {
        IpAddr::V4(address) => blocked_v4(address),
        IpAddr::V6(address) => blocked_v6(address)?,
    };
    Some(match blocked {
        Some(blocked) => Err(EgressError::BlockedAddress(blocked)),
        None => Ok(()),
    })
}

proptest! {
    #![proptest_config(seeded(2048))]

    // Every address gets the registry decision, as a resolved address and as the literal host
    // the screen reads from a URL.
    #[test]
    fn addresses_follow_registry(address in ip_address()) {
        let expected = decision(address);
        prop_assert!(expected.is_some(), "{} is not judged", address);
        let expected = expected.unwrap_or(Ok(()));
        let policy = EgressPolicy::strict();
        prop_assert_eq!(policy.check(address), expected.clone());
        let literal = match address {
            IpAddr::V4(v4) => v4.to_string(),
            IpAddr::V6(v6) => format!("[{v6}]"),
        };
        prop_assert_eq!(policy.check_host(&literal), expected);
    }

    // Mapped and NAT64 forms take the decision of the IPv4 address they carry; compatible,
    // 6to4, Teredo and local NAT64 forms are refused whatever they carry.
    #[test]
    fn embeddings_keep_decision(address in v4_address(), noise in any::<u128>()) {
        let policy = EgressPolicy::strict();
        let value = u32::from(address);
        let expected = decision(IpAddr::V4(address)).unwrap_or(Ok(()));
        for prefix in [MAPPED.0, NAT64.0] {
            let carried = Ipv6Addr::from(u128::from(prefix) | u128::from(value));
            prop_assert_eq!(policy.check(IpAddr::V6(carried)), expected.clone());
        }
        let low = |bits: u32| noise & ((1u128 << bits) - 1);
        let teredo = (low(96) & !0xffff_ffff) | u128::from(!value);
        let local = u128::from(Ipv6Addr::new(0x64, 0xff9b, 1, 0, 0, 0, 0, 0)) | low(80);
        for refused in [
            u128::from(value),
            (0x2002u128 << 112) | (u128::from(value) << 80) | low(80),
            (0x2001_0000u128 << 96) | teredo,
            local,
        ] {
            let refused = IpAddr::V6(Ipv6Addr::from(refused));
            prop_assert_eq!(policy.check(refused), Err(EgressError::BlockedAddress(refused)));
        }
    }

    // The loopback fixture opens loopback in every spelling and nothing else. A node deny list
    // only adds refusals, wins over the fixture and reports the spelling it matched.
    #[test]
    fn seams_change_named(
        address in ip_address(),
        others in vec((ip_address(), 0u8..=128), 0..3),
        prefix in 0u8..=128,
        unwrapped in any::<bool>(),
    ) {
        let base = EgressPolicy::strict().check(address);
        let normalized = normalize(address);
        let looped = address.is_loopback() || normalized.is_loopback();
        let fixture = if looped { Ok(()) } else { base.clone() };
        prop_assert_eq!(EgressPolicy::loopback().check(address), fixture.clone());
        let near = if unwrapped { normalized } else { address };
        let mut nets = others;
        nets.push((near, prefix));
        let nets: Vec<(IpAddr, u8)> = (nets.into_iter())
            .map(|(network, prefix)| (network, prefix.min(width(network))))
            .collect();
        let narrowed = |policy: EgressPolicy| {
            let texts = nets.iter().map(|(network, prefix)| format!("{network}/{prefix}"));
            policy.with_deny(texts.map(|text| text.parse().expect("a network")).collect())
        };
        let matched = |target: IpAddr| nets.iter().any(|&net| covers(net, target));
        let refused = |blocked: IpAddr| Err(EgressError::BlockedAddress(blocked));
        let (strict, fixture) = match (matched(address), matched(normalized)) {
            (true, _) => (refused(address), refused(address)),
            (false, true) => (refused(normalized), refused(normalized)),
            (false, false) => (base, fixture),
        };
        prop_assert_eq!(narrowed(EgressPolicy::strict()).check(address), strict);
        prop_assert_eq!(narrowed(EgressPolicy::loopback()).check(address), fixture);
    }
}

// Every URL spelling of an address reaches the client as that address, and the screen gives it
// the registry decision; a zone identifier never parses.
#[test]
fn spellings_carry_address() {
    let http = reqwest::Client::new();
    let decoration = (
        select(SCHEMES.to_vec()),
        select(USERS.to_vec()),
        select(PORTS.to_vec()),
        select(TAILS.to_vec()),
    );
    proptest!(seeded(512), |(address in ip_address(), parts in decoration)| {
        let (scheme, user, port, tail) = parts;
        for (host, carried) in spellings(address) {
            let text = format!("{scheme}://{user}{host}{port}{tail}");
            let url = reqwest::Url::parse(&text)
                .map_err(|error| TestCaseError::fail(format!("{text}: {error}")))?;
            let read = (url.host_str())
                .map(|host| host.trim_start_matches('[').trim_end_matches(']').parse::<IpAddr>());
            prop_assert_eq!(read, Some(Ok(carried)), "{}", text);
            let expected = decision(carried);
            prop_assert!(expected.is_some(), "{} is not judged", carried);
            prop_assert_eq!(screen(&http, url), expected.unwrap_or(Ok(())), "{}", text);
        }
        if let IpAddr::V6(v6) = address {
            for zone in ["%25eth0", "%eth0", "%251"] {
                let text = format!("{scheme}://[{v6}{zone}]/");
                prop_assert!(reqwest::Url::parse(&text).is_err(), "{} parses", text);
            }
        }
    });
}

// A host the screen passes as a name is one no legacy resolver reads as an address; every
// numeric spelling turns into an address the screen judges.
#[test]
fn names_stay_names() {
    let http = reqwest::Client::new();
    let names = vec(select(LABELS.to_vec()), 1..6);
    proptest!(seeded(512), |(labels in names, dot in any::<bool>())| {
        let name = labels.join(".") + if dot { "." } else { "" };
        // A name the parser refuses never reaches the screen.
        let Ok(url) = reqwest::Url::parse(&format!("http://{name}/")) else {
            return Ok(());
        };
        let host = url.host_str().unwrap_or_default().to_string();
        match host.trim_start_matches('[').trim_end_matches(']').parse::<IpAddr>() {
            Ok(address) => {
                let expected = decision(address);
                prop_assert!(expected.is_some(), "{} is not judged", address);
                prop_assert_eq!(screen(&http, url), expected.unwrap_or(Ok(())));
            }
            Err(_) => {
                prop_assert!(!numeric_host(&host), "{} from {} reads as an address", host, name);
                prop_assert_eq!(screen(&http, url), Ok(()));
            }
        }
    });
}

/// The connection screen of `url` under the strict policy, without its request.
fn screen(http: &reqwest::Client, url: reqwest::Url) -> Result<(), EgressError> {
    screened((http, &EgressPolicy::strict()), reqwest::Method::GET, url).map(drop)
}

fn v4_address() -> impl Strategy<Value = Ipv4Addr> {
    let inside = (select(V4_RANGES.to_vec()), any::<u32>()).prop_map(|(range, noise)| {
        let (first, last) = span_v4(range);
        Ipv4Addr::from(first | (noise & (last - first)))
    });
    let metadata = select(METADATA.to_vec()).prop_map(Ipv4Addr::from);
    prop_oneof![inside, select(v4_edges()), metadata, any::<Ipv4Addr>()]
}

fn v6_address() -> impl Strategy<Value = Ipv6Addr> {
    let ranges = select([&V6_RANGES[..], &V6_REACHABLE[..]].concat());
    let inside = (ranges, any::<u128>()).prop_map(|(range, noise)| {
        let (first, last) = span_v6(range);
        Ipv6Addr::from(first | (noise & (last - first)))
    });
    let embedded = (select(vec![MAPPED.0, NAT64.0]), v4_address())
        .prop_map(|(prefix, v4)| Ipv6Addr::from(u128::from(prefix) | u128::from(u32::from(v4))));
    let global = any::<u128>().prop_map(|noise| Ipv6Addr::from((1u128 << 125) | (noise >> 3)));
    prop_oneof![inside, embedded, global, select(v6_edges())]
}

/// The first and last address of each range and the addresses just outside it.
fn v4_edges() -> Vec<Ipv4Addr> {
    (V4_RANGES.iter())
        .flat_map(|&range| {
            let (first, last) = span_v4(range);
            [
                first.checked_sub(1),
                Some(first),
                Some(last),
                last.checked_add(1),
            ]
        })
        .flatten()
        .map(Ipv4Addr::from)
        .collect()
}

/// The same for IPv6, without neighbours that fall into space the registry does not judge.
fn v6_edges() -> Vec<Ipv6Addr> {
    let ranges = [&V6_RANGES[..], &V6_REACHABLE[..], &[MAPPED, NAT64][..]].concat();
    (ranges.into_iter())
        .flat_map(|range| {
            let (first, last) = span_v6(range);
            [
                first.checked_sub(1),
                Some(first),
                Some(last),
                last.checked_add(1),
            ]
        })
        .flatten()
        .map(Ipv6Addr::from)
        .filter(|address| blocked_v6(*address).is_some())
        .collect()
}

fn span_v4((first, prefix): ([u8; 4], u8)) -> (u32, u32) {
    let first = u32::from_be_bytes(first);
    (
        first,
        first | u32::MAX.checked_shr(prefix.into()).unwrap_or(0),
    )
}

fn span_v6((first, prefix): (Ipv6Addr, u8)) -> (u128, u128) {
    let first = u128::from(first);
    (
        first,
        first | u128::MAX.checked_shr(prefix.into()).unwrap_or(0),
    )
}

/// The address the screen reports for `address`, or `None` when it must pass.
fn blocked_v4(address: Ipv4Addr) -> Option<IpAddr> {
    let value = u32::from(address);
    let inside = V4_RANGES.iter().any(|&range| {
        let (first, last) = span_v4(range);
        (first..=last).contains(&value)
    });
    inside.then_some(IpAddr::V4(address))
}

/// Like [`blocked_v4`]; the outer `None` marks space the registry does not judge.
fn blocked_v6(address: Ipv6Addr) -> Option<Option<IpAddr>> {
    let value = u128::from(address);
    let within = |range: &(Ipv6Addr, u8)| {
        let (first, last) = span_v6(*range);
        (first..=last).contains(&value)
    };
    if within(&MAPPED) || within(&NAT64) {
        return Some(blocked_v4(Ipv4Addr::from(value as u32)));
    }
    if V6_REACHABLE.iter().any(within) {
        return Some(None);
    }
    if V6_RANGES.iter().any(within) {
        return Some(Some(IpAddr::V6(address)));
    }
    (value >> 125 == 1).then_some(None)
}

/// Host spellings of `address` a URL parser reads, each with the address it must carry.
fn spellings(address: IpAddr) -> Vec<(String, IpAddr)> {
    let v6 = match address {
        IpAddr::V4(v4) => return v4_spellings(v4),
        IpAddr::V6(v6) => v6,
    };
    let [a, b, c, d, e, f, ..] = v6.segments();
    let full = (v6.segments().iter())
        .map(|segment| format!("{segment:x}"))
        .collect::<Vec<_>>()
        .join(":");
    let dotted = Ipv4Addr::from(u128::from(v6) as u32);
    let forms = [
        format!("[{v6}]"),
        format!("[{full}]"),
        format!("[{}]", full.to_uppercase()),
        format!("[{a:04x}:{b:04x}:{c:04x}:{d:04x}:{e:04x}:{f:04x}:{dotted}]"),
    ];
    forms.into_iter().map(|form| (form, address)).collect()
}

fn v4_spellings(address: Ipv4Addr) -> Vec<(String, IpAddr)> {
    let [a, b, c, d] = address.octets();
    let value = u32::from(address);
    let dotted = address.to_string();
    let forms = [
        dotted.clone(),
        format!("{dotted}."),
        value.to_string(),
        format!("0x{value:x}"),
        format!("0X{value:08X}"),
        format!("0{a:o}.0{b:o}.0{c:o}.0{d:o}"),
        format!("0x{a:x}.{b}.0{c:o}.{d}"),
        format!("{a}.{}", value & 0x00ff_ffff),
        format!("{a}.{b}.{}", value & 0xffff),
        (dotted.bytes().map(|byte| format!("%{byte:02X}")))
            .collect::<Vec<_>>()
            .concat(),
        dotted.replace('.', "%2e"),
        (dotted.chars())
            .filter_map(|character| char::from_u32(u32::from(character) + 0xfee0))
            .collect(),
        dotted.replace('.', "\u{3002}"),
    ];
    let mut spelled: Vec<(String, IpAddr)> = (forms.into_iter())
        .map(|form| (form, IpAddr::V4(address)))
        .collect();
    let translated = Ipv6Addr::from(u128::from(NAT64.0) | u128::from(value));
    spelled.push((
        format!("[::ffff:{dotted}]"),
        IpAddr::V6(address.to_ipv6_mapped()),
    ));
    spelled.push((format!("[64:ff9b::{dotted}]"), IpAddr::V6(translated)));
    spelled
}

/// Whether a legacy resolver such as `inet_aton` would read `host` as an IPv4 address.
fn numeric_host(host: &str) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host);
    let parts: Vec<&str> = host.split('.').collect();
    parts.len() <= 4
        && parts.iter().all(|part| {
            let (digits, radix) = match part.strip_prefix("0x").or_else(|| part.strip_prefix("0X"))
            {
                Some(hex) => (hex, 16),
                None => (*part, 10),
            };
            !digits.is_empty() && digits.chars().all(|digit| digit.is_digit(radix))
        })
}

/// The longest prefix length of the family of `address`.
fn width(address: IpAddr) -> u8 {
    match address {
        IpAddr::V4(_) => 32,
        IpAddr::V6(_) => 128,
    }
}

/// Whether the network `(base, prefix)` holds `target`; host bits of `base` do not count.
fn covers((base, prefix): (IpAddr, u8), target: IpAddr) -> bool {
    match (base, target) {
        (IpAddr::V4(base), IpAddr::V4(target)) => {
            let host = u32::MAX.checked_shr(prefix.into()).unwrap_or(0);
            (u32::from(base) | host) == (u32::from(target) | host)
        }
        (IpAddr::V6(base), IpAddr::V6(target)) => {
            let host = u128::MAX.checked_shr(prefix.into()).unwrap_or(0);
            (u128::from(base) | host) == (u128::from(target) | host)
        }
        _ => false,
    }
}
