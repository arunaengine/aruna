//! Property tests of host routing: a request names at most one host, each host keeps its own
//! decision, and a session cookie opens only on the host it was sealed for.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::Request;
use axum::http::header::{COOKIE, HOST, HeaderValue};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use proptest::collection::vec;
use proptest::option;
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

use crate::hosts::{HostCache, normalize};
use crate::session::{Sealer, Session, VISITOR, now_seconds, return_path};
use crate::settings::Settings;
use crate::upstream::{Answer, Decision};
use crate::visit::Visit;
use crate::{Gateway, policy, request_host};

/// Applet hosts where one is a prefix, a suffix, a label or a near spelling of another.
pub(crate) const NAMES: [&str; 8] = [
    "bakta.apps.test",
    "evilbakta.apps.test",
    "a.bakta.apps.test",
    "bakta.apps.test.evil",
    "apps.test",
    "bakta-1.apps.test",
    "xn--bcher-kva.apps.test",
    "bakta.apps.tes",
];

const APPLETS: [&str; 3] = [
    "01K8W1B3D5F7H9KMQ1S3V5X7Z2",
    "01K8W1B3D5F7H9KMQ1S3V5X7Z3",
    "01K8W1B3D5F7H9KMQ1S3V5X7Z4",
];

/// How many ways [`spelled`] knows to break a host; zero keeps it valid.
const MANGLES: usize = 9;

/// A proptest configuration with a fixed seed that writes no regression files.
pub(crate) fn seeded(cases: u32) -> ProptestConfig {
    ProptestConfig {
        rng_seed: RngSeed::Fixed(0x5eed_9a7e),
        failure_persistence: None,
        ..ProptestConfig::with_cases(cases)
    }
}

/// `host` as a client writes it: the case of each letter from `upper`, trailing dots and a port,
/// and for a non-zero `mangle` one change that makes it no DNS name.
pub(crate) fn spelled(
    host: &str,
    upper: u64,
    dots: usize,
    port: Option<u16>,
    mangle: usize,
) -> String {
    let cased: String = (host.chars().enumerate())
        .map(|(index, character)| match upper & (1 << (index % 64)) {
            0 => character,
            _ => character.to_ascii_uppercase(),
        })
        .collect();
    let host = match mangle {
        0 => cased,
        1 => format!("user@{cased}"),
        2 => format!("{cased}%2e"),
        3 => format!("{cased}/x"),
        4 => format!("[{cased}]"),
        5 => format!("{cased} "),
        6 => format!("ü{cased}"),
        7 => cased.replacen('.', "..", 1),
        _ => format!("{}.{cased}", "a".repeat(64)),
    };
    let port = port.map(|port| format!(":{port}")).unwrap_or_default();
    format!("{host}{}{port}", ".".repeat(dots))
}

proptest! {
    #![proptest_config(seeded(1024))]

    // Case, trailing dots and a port map a spelling to its one host; a spelling with userinfo,
    // percent-encoding, a path, brackets, spaces, non-ASCII, empty or long labels maps to none.
    #[test]
    fn spellings_route_once(
        index in 0..NAMES.len(),
        other in 0..NAMES.len(),
        upper in any::<u64>(),
        dots in 0usize..3,
        port in option::of(any::<u16>()),
        mangle in 0..MANGLES,
    ) {
        let routed = normalize(&spelled(NAMES[index], upper, dots, port, mangle));
        let expected = (mangle == 0).then(|| NAMES[index].to_string());
        prop_assert_eq!(&routed, &expected);
        prop_assert_eq!(routed.as_deref() == Some(NAMES[other]), mangle == 0 && index == other);
    }

    // A request routes by its one `Host` header or its URI authority; two headers, a header the
    // gateway refuses or a disagreeing authority route nowhere.
    #[test]
    fn requests_route_once(hosts in vec(spelling(), 0..3), authority in option::of(spelling())) {
        let authority = authority.filter(|(_, routed)| routed.is_some());
        let uri = match &authority {
            Some((text, _)) => format!("http://{text}/x"),
            None => "/x".to_string(),
        };
        let mut builder = Request::builder().uri(uri);
        for (text, _) in &hosts {
            // Raw bytes, so a non-ASCII host reaches the gateway as a client can send it.
            let value = HeaderValue::from_bytes(text.as_bytes()).expect("no control byte");
            builder = builder.header(HOST, value);
        }
        let Ok(request) = builder.body(Body::empty()) else {
            return Ok(());
        };
        let expected = match (hosts.as_slice(), &authority) {
            ([_, _, ..], _) => None,
            ([(_, header)], Some((_, uri))) => {
                header.clone().filter(|header| Some(header) == uri.as_ref())
            }
            ([(_, header)], None) => header.clone(),
            ([], Some((_, uri))) => uri.clone(),
            ([], None) => None,
        };
        prop_assert_eq!(request_host(&request), expected);
    }

    // Under any calls each host answers its own latest decision until it expires or is forgotten,
    // never the decision of another host; a small cache may only forget sooner.
    #[test]
    fn cache_keeps_owners(
        steps in vec(step(), 1..48),
        capacity in prop_oneof![1usize..8, Just(64usize)],
    ) {
        let cache = HostCache::new(NonZeroUsize::new(capacity).unwrap_or(NonZeroUsize::MIN));
        let mut now = Instant::now();
        let mut model: HashMap<usize, (Option<usize>, Instant)> = HashMap::new();
        for step in steps {
            match step {
                Step::Put(host, applet, age) => {
                    let decided = applet.map(|applet| answer(APPLETS[applet], age));
                    cache.put(NAMES[host], decided, now);
                    let life = if applet.is_some() { u64::from(age).min(30) } else { 5 };
                    model.insert(host, (applet, now + Duration::from_secs(life)));
                }
                Step::Get(host) => {
                    let seen = (cache.get(NAMES[host], now))
                        .map(|decided| decided.map(|answer| answer.decision.applet_id.clone()));
                    let live = (model.get(&host))
                        .filter(|(_, expires)| *expires > now)
                        .map(|(applet, _)| applet.map(|applet| APPLETS[applet].to_string()));
                    if live.is_none() {
                        model.remove(&host);
                    }
                    if capacity >= NAMES.len() {
                        prop_assert_eq!(seen, live, "host {}", NAMES[host]);
                    } else {
                        let kept = seen.is_none() || seen == live;
                        prop_assert!(kept, "host {} answered {:?}", NAMES[host], seen);
                    }
                }
                Step::Forget(applet, hosts) => {
                    let named: Vec<String> =
                        hosts.iter().map(|&host| NAMES[host].to_string()).collect();
                    cache.forget(APPLETS[applet], &named);
                    model.retain(|host, (owner, _)| {
                        !hosts.contains(host) && *owner != Some(applet)
                    });
                }
                Step::Clear => {
                    cache.clear();
                    model.clear();
                }
                Step::Wait(seconds) => now += Duration::from_secs(seconds),
            }
        }
    }

    // No text makes a parser panic. A routed host is a lowercase DNS name that routes to itself,
    // a return path stays on the host, an origin is one printable token with a web scheme and
    // no path, and no text opens a cookie.
    #[test]
    fn parsers_stay_total(
        text in prop_oneof![
            any::<String>(),
            "[a-zA-Z0-9.:@%/?#_ \\[\\]\\\\-]{0,40}",
            "(https?|HTTP|ftp)://[a-z0-9.;,'\"-]{1,12}(:[0-9]{1,5})?/?",
        ],
        bytes in vec(any::<u8>(), 0..96),
    ) {
        if let Some(host) = normalize(&text) {
            prop_assert!(host.len() <= 253, "{}", host);
            let labels = host.split('.').all(|label| {
                (1..=63).contains(&label.len()) && !label.starts_with('-') && !label.ends_with('-')
            });
            prop_assert!(labels, "{}", host);
            let lower = (host.bytes()).all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-.".contains(&byte)
            });
            prop_assert!(lower, "{}", host);
            prop_assert_eq!(normalize(&host), Some(host.clone()));
        }
        let path = return_path(Some(&text));
        prop_assert!(path == "/" || path == text, "{}", path);
        let base = path.split(['?', '#']).next().unwrap_or_default();
        prop_assert!(path.starts_with('/') && !path.starts_with("//") && !path.contains('\\'));
        let reserved = ["/_aruna", "/_edge"].iter().any(|root| {
            base == *root || base.starts_with(&format!("{root}/"))
        });
        prop_assert!(!reserved, "{}", path);
        if let Some(origin) = policy::origin(&text) {
            let rest = (origin.strip_prefix("https://")).or_else(|| origin.strip_prefix("http://"));
            let bare = rest.is_some_and(|rest| !rest.contains(['/', '?', '#', '@', '\\']));
            prop_assert!(bare, "{}", origin);
            prop_assert!(origin.bytes().all(|byte| byte.is_ascii_graphic()), "{}", origin);
        }
        let sealer = Sealer::new("edge-secret");
        let forged = URL_SAFE_NO_PAD.encode(bytes);
        prop_assert!(sealer.open(NAMES[0], &forged, 0).is_none());
        prop_assert!(sealer.open(NAMES[0], &text, 0).is_none());
        prop_assert!(sealer.open_guest(NAMES[0], &forged, 0).is_none());
        let built = Request::builder().uri("/").header(HOST, text.as_str()).body(Body::empty());
        if let Ok(request) = built {
            prop_assert_eq!(request_host(&request), normalize(&text));
        }
    }
}

// A visitor session opens only on the host it was sealed for and only for its own applet,
// however the client spells that host.
#[test]
fn cookies_follow_route() {
    let gateway = Gateway::new(settings()).expect("a gateway");
    let visits = (
        0..NAMES.len(),
        any::<u64>(),
        0usize..3,
        option::of(any::<u16>()),
    );
    proptest!(seeded(256), |(sealed in 0..NAMES.len(), visited in visits, same in any::<bool>())| {
        let (index, upper, dots, port) = visited;
        let session = Session {
            applet_id: APPLETS[0].to_string(),
            token: "visitor-token".to_string(),
            preview: false,
            expires: now_seconds() + 3600,
            pick: None,
        };
        let cookie = gateway.sealer.seal(NAMES[sealed], &session);
        prop_assert!(cookie.is_some());
        let request = Request::builder()
            .uri("/")
            .header(HOST, spelled(NAMES[index], upper, dots, port, 0))
            .header(COOKIE, format!("{VISITOR}={}", cookie.unwrap_or_default()))
            .body(Body::empty())
            .map_err(|error| TestCaseError::fail(error.to_string()))?;
        let routed = request_host(&request);
        prop_assert_eq!(routed.as_deref(), Some(NAMES[index]));
        let applet = if same { APPLETS[0] } else { APPLETS[1] };
        let headers = request.headers();
        let visit = Visit::read(&gateway, routed.unwrap_or_default(), answer(applet, 30), headers);
        prop_assert_eq!(visit.host.as_str(), NAMES[index]);
        prop_assert_eq!(visit.visitor.is_some(), sealed == index && same);
    });
}

/// One call on the decision cache, by index into [`NAMES`] and [`APPLETS`].
#[derive(Clone, Debug)]
enum Step {
    Put(usize, Option<usize>, u32),
    Get(usize),
    Forget(usize, Vec<usize>),
    Clear,
    Wait(u64),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        3 => (0..NAMES.len(), option::of(0..APPLETS.len()), 0u32..60)
            .prop_map(|(host, applet, age)| Step::Put(host, applet, age)),
        4 => (0..NAMES.len()).prop_map(Step::Get),
        1 => (0..APPLETS.len(), vec(0..NAMES.len(), 0..3))
            .prop_map(|(applet, hosts)| Step::Forget(applet, hosts)),
        1 => Just(Step::Clear),
        2 => (0u64..40).prop_map(Step::Wait),
    ]
}

/// A spelling of one of [`NAMES`] with the host it must route to, `None` when it is mangled.
fn spelling() -> impl Strategy<Value = (String, Option<String>)> {
    let parts = (
        0..NAMES.len(),
        any::<u64>(),
        0usize..3,
        option::of(any::<u16>()),
        0..MANGLES,
    );
    parts.prop_map(|(index, upper, dots, port, mangle)| {
        let routed = (mangle == 0).then(|| NAMES[index].to_string());
        (spelled(NAMES[index], upper, dots, port, mangle), routed)
    })
}

/// A live public decision of `applet_id`, as a node sends it.
fn answer(applet_id: &str, max_age_s: u32) -> Arc<Answer> {
    let decision = serde_json::json!({
        "applet_id": applet_id, "custom_domain": false, "serving": "live", "version": 1,
        "access": "public", "portal_origin": null, "max_age_s": max_age_s
    });
    let decision: Decision = serde_json::from_value(decision).expect("a decision");
    Arc::new(Answer { decision, node: 0 })
}

/// Settings of a gateway whose node is never asked, since no test here sends a request.
pub(crate) fn settings() -> Settings {
    Settings {
        edge_key: "edge-secret".to_string(),
        upstreams: vec!["http://127.0.0.1:9".to_string()],
        listen: SocketAddr::from(([127, 0, 0, 1], 0)),
        trusted_proxy: None,
        host_cache: NonZeroUsize::MIN,
        metrics: None,
        extra_roots: Vec::new(),
    }
}
