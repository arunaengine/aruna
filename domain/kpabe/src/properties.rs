//! Property tests of KEM correctness, soundness, collusion, encodings, determinism and limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use alloc::{collections::BTreeSet, vec, vec::Vec};
use core::ops::Range;
use std::sync::OnceLock;

use bls12_381_plus::{G1Projective, G2Projective};
use proptest::collection::btree_set;
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::RngSeed;
use rand::{SeedableRng, rngs::StdRng};
use zeroize::Zeroizing;

use crate::encoding::{Reader, encode_key, header};
use crate::envelope::{Envelope, open, seal};
use crate::policy::{Attribute, Policy};
use crate::scheme::{
    Ciphertext, KemKey, MasterSecret, PublicParameters, UserKey, decapsulate, encapsulate, issue,
    setup_from_seed,
};
use crate::*;

const CONTEXT: &[u8] = b"property context";
const GENERATION: &[u8] = b"bucket generation";
const OBJECT: [u8; 32] = [5; 32];
const KINDS: [Kind; 4] = [
    Kind::Parameters,
    Kind::Ciphertext,
    Kind::Key,
    Kind::Envelope,
];

type Plan = (BTreeSet<u64>, BTreeSet<Attribute>, bool);

proptest! {
    #![proptest_config(config(32))]

    /// A satisfying attribute set recovers the KEM key, and the envelope opens to its object key.
    #[test]
    fn satisfied_policies_open(
        (policy, facts) in satisfied(),
        seed in any::<[u8; 32]>(),
        object in any::<[u8; 32]>(),
    ) {
        let (parameters, master) = fixture();
        let mut rng = StdRng::from_seed(seed);
        let key = issue(parameters, master, &policy, &mut rng)?;
        let (ciphertext, shared) = encapsulate(parameters, &facts, &mut rng)?;
        prop_assert_eq!(derived(&decapsulate(parameters, &key, &ciphertext)?), derived(&shared));
        let envelope = seal(parameters, &facts, &object, CONTEXT, &mut rng)?;
        let envelope = Envelope::from_bytes(parameters, &envelope.to_bytes()?)?;
        let imported = import(parameters, &encode_key(&key)?)?;
        let opened = open(parameters, &imported, &envelope, CONTEXT)?;
        prop_assert_eq!(opened.as_bytes(), &object);
    }

    /// A set that lacks the domain, every admitted epoch or every admitted scope is refused.
    #[test]
    fn unsatisfied_policies_refuse((policy, facts) in unsatisfied(), seed in any::<[u8; 32]>()) {
        let (parameters, master) = fixture();
        let mut rng = StdRng::from_seed(seed);
        let key = issue(parameters, master, &policy, &mut rng)?;
        let (ciphertext, _) = encapsulate(parameters, &facts, &mut rng)?;
        prop_assert!(decapsulate(parameters, &key, &ciphertext).is_err());
        let envelope = seal(parameters, &facts, &OBJECT, CONTEXT, &mut rng)?;
        prop_assert!(open(parameters, &key, &envelope, CONTEXT).is_err());
    }

    /// Rows pooled from keys that each miss one requirement, or relabeled rows, never open.
    #[test]
    fn pooled_keys_refuse(
        (domain, epoch, scope) in (domain(), 1u64..6, scope()),
        missing in 0usize..3,
        shift in 0usize..2,
        plans in prop::array::uniform2(plan()),
        picks in prop::array::uniform3(any::<Index>()),
        second_base in any::<bool>(),
        with_scope in any::<bool>(),
        seed in any::<[u8; 32]>(),
    ) {
        let (parameters, master) = fixture();
        let mut rng = StdRng::from_seed(seed);
        let gaps = [missing, (missing + 1 + shift) % 3];
        let mut keys = Vec::new();
        for (gap, plan) in gaps.into_iter().zip(&plans) {
            let policy = partial_policy(&domain, epoch, &scope, gap, plan);
            keys.push(issue(parameters, master, &policy, &mut rng)?);
        }
        let facts = [Attribute::Domain(domain.clone()), Attribute::Epoch(epoch), scope.clone()];
        let envelope = seal(parameters, &facts, &OBJECT, CONTEXT, &mut rng)?;
        for key in &keys {
            prop_assert!(open(parameters, key, &envelope, CONTEXT).is_err());
        }
        let scopes = if with_scope { vec![scope] } else { Vec::new() };
        let target = Policy::new(&domain, &[epoch], &scopes)?;
        let every: Vec<_> = keys.iter().flat_map(|key| key.rows.iter().copied()).collect();
        let mut rows = Vec::new();
        for (label, pick) in target.labels().iter().zip(picks) {
            let honest: Vec<_> = keys
                .iter()
                .flat_map(|key| key.policy.labels().into_iter().zip(key.rows.iter().copied()))
                .filter(|(own, _)| own == label)
                .map(|(_, row)| row)
                .collect();
            rows.push(*pick.get(if honest.is_empty() { &every } else { &honest }));
        }
        let pooled = UserKey {
            policy: target,
            base: Zeroizing::new(*keys[usize::from(second_base)].base),
            rows: Zeroizing::new(rows),
            fingerprint: parameters.fingerprint,
        };
        prop_assert!(open(parameters, &pooled, &envelope, CONTEXT).is_err());
    }

    /// Encodings decode back to equal values and re-encode to the same bytes.
    #[test]
    fn encodings_round_trip((policy, facts) in satisfied(), seed in any::<[u8; 32]>()) {
        let (parameters, master) = fixture();
        let mut rng = StdRng::from_seed(seed);
        let key = issue(parameters, master, &policy, &mut rng)?;
        let encoded = encode_key(&key)?;
        prop_assert_eq!(key.seal(|bytes| Ok(bytes.to_vec()))?, encoded.to_vec());
        let imported = import(parameters, &encoded)?;
        prop_assert_eq!(imported.policy(), &policy);
        prop_assert_eq!(decode(Kind::Key, &encoded), Some(encoded.to_vec()));
        let reversed: Vec<_> = facts.iter().rev().cloned().collect();
        let envelope = seal(parameters, &reversed, &OBJECT, CONTEXT, &mut rng)?;
        prop_assert_eq!(envelope.ciphertext.attributes(), &facts[..]);
        let ciphertext = envelope.ciphertext.to_bytes()?;
        prop_assert_eq!(decode(Kind::Ciphertext, &ciphertext), Some(ciphertext));
        let bytes = envelope.to_bytes()?;
        prop_assert_eq!(decode(Kind::Envelope, &bytes), Some(bytes));
    }

    /// Open and decoding refuse another context, other parameters and another fingerprint.
    #[test]
    fn bindings_refuse(
        (policy, facts) in satisfied(),
        seed in any::<[u8; 32]>(),
        context in prop::collection::vec(any::<u8>(), 1..24),
        fingerprint in any::<[u8; 32]>(),
    ) {
        let (parameters, master) = fixture();
        let mut rng = StdRng::from_seed(seed);
        let key = issue(parameters, master, &policy, &mut rng)?;
        let envelope = seal(parameters, &facts, &OBJECT, CONTEXT, &mut rng)?;
        if context != CONTEXT {
            prop_assert!(open(parameters, &key, &envelope, &context).is_err());
        }
        let bytes = envelope.to_bytes()?;
        let encoded = encode_key(&key)?;
        for other in foreign() {
            prop_assert!(open(other, &key, &envelope, CONTEXT).is_err());
            prop_assert!(decapsulate(other, &key, &envelope.ciphertext).is_err());
            prop_assert!(Envelope::from_bytes(other, &bytes).is_err());
            prop_assert!(import(other, &encoded).is_err());
            prop_assert!(issue(other, master, &policy, &mut rng).is_err());
        }
        let encoded = parameters.to_bytes();
        if fingerprint != parameters.fingerprint {
            prop_assert!(PublicParameters::from_bytes(&encoded, GENERATION, &fingerprint).is_err());
        }
        if context != GENERATION {
            let refused = PublicParameters::from_bytes(&encoded, &context, &parameters.fingerprint);
            prop_assert!(refused.is_err());
        }
    }
}

proptest! {
    #![proptest_config(config(8))]

    /// The same seed and inputs give the same keys, ciphertexts and envelopes.
    #[test]
    fn seeded_issue_repeats((policy, facts) in satisfied(), seed in any::<[u8; 32]>()) {
        let (parameters, master) = fixture();
        let run = || -> Result<_, Error> {
            let mut rng = StdRng::from_seed(seed);
            let key = issue(parameters, master, &policy, &mut rng)?;
            let (ciphertext, shared) = encapsulate(parameters, &facts, &mut rng)?;
            let envelope = seal(parameters, &facts, &OBJECT, CONTEXT, &mut rng)?;
            Ok((
                encode_key(&key)?.to_vec(),
                ciphertext.to_bytes()?,
                derived(&shared),
                envelope.to_bytes()?,
            ))
        };
        prop_assert_eq!(run()?, run()?);
    }

    /// Setup repeats for one seed and context, and imports its own encoding.
    #[test]
    fn seeded_setup_repeats(
        seed in any::<[u8; 32]>(),
        other in any::<[u8; 32]>(),
        context in prop::collection::vec(any::<u8>(), 1..24),
    ) {
        prop_assume!(seed != other);
        let (parameters, master) = setup_from_seed(&seed, &context)?;
        let (again, repeated) = setup_from_seed(&seed, &context)?;
        let bytes = parameters.to_bytes();
        prop_assert_eq!(&again.to_bytes(), &bytes);
        prop_assert!(*master.scalars == *repeated.scalars);
        let imported = PublicParameters::from_bytes(&bytes, &context, &parameters.fingerprint)?;
        prop_assert_eq!(imported.to_bytes(), bytes);
        prop_assert_ne!(setup_from_seed(&other, &context)?.0.fingerprint, parameters.fingerprint);
    }
}

proptest! {
    #![proptest_config(config(256))]

    /// A changed envelope byte never opens to another object key, and opens at all only
    /// inside the ciphertext attribute labels and rows, which the sealed key does not bind.
    #[test]
    fn tampering_never_opens(position in any::<Index>(), mask in 1u8..) {
        let (parameters, _) = fixture();
        let sample = sample();
        let mut bytes = sample.encodings[Kind::Envelope as usize - 1].clone();
        let position = position.index(bytes.len());
        bytes[position] ^= mask;
        let opened = Envelope::from_bytes(parameters, &bytes)
            .and_then(|envelope| open(parameters, &sample.key, &envelope, CONTEXT));
        if let Ok(object) = opened {
            prop_assert_eq!(object.as_bytes(), &OBJECT);
            prop_assert!(sample.unbound.iter().any(|range| range.contains(&position)));
        }
    }
}

proptest! {
    #![proptest_config(config(512))]

    /// A flipped, truncated or extended encoding never panics; any accepted one is canonical.
    #[test]
    fn mutations_stay_canonical(
        kind in prop::sample::select(&KINDS[..]),
        mode in 0u8..3,
        position in any::<Index>(),
        mask in 1u8..,
        tail in prop::collection::vec(any::<u8>(), 1..8),
    ) {
        let mut bytes = sample().encodings[kind as usize - 1].clone();
        match mode {
            0 => {
                let index = position.index(bytes.len());
                bytes[index] ^= mask;
            }
            1 => bytes.truncate(position.index(bytes.len())),
            _ => bytes.extend_from_slice(&tail),
        }
        let decoded = decode(kind, &bytes);
        if mode != 0 {
            prop_assert!(decoded.is_none());
        } else if let Some(encoded) = decoded {
            prop_assert_eq!(encoded, bytes);
        }
    }
}

proptest! {
    #![proptest_config(config(1024))]

    /// Arbitrary bytes, with or without a valid header, never panic and are canonical if accepted.
    #[test]
    fn arbitrary_bytes_canonical(
        kind in prop::sample::select(&KINDS[..]),
        framed in any::<bool>(),
        raw in prop::collection::vec(any::<u8>(), 0..512),
    ) {
        let mut bytes = Vec::new();
        if framed {
            bytes = header(kind as u8, &fixture().0.fingerprint);
        }
        bytes.extend_from_slice(&raw);
        if let Some(encoded) = decode(kind, &bytes) {
            prop_assert_eq!(encoded, bytes);
        }
    }

    /// Field lists with equal concatenations frame apart, and every frame parses back.
    #[test]
    fn framing_is_injective(
        joined in prop::collection::vec(0u8..3, 0..10),
        first in prop::collection::vec(any::<Index>(), 0..4),
        second in prop::collection::vec(any::<Index>(), 0..4),
    ) {
        let first = split(&joined, &first);
        let second = split(&joined, &second);
        let framed = [&first, &second].map(|fields| {
            let slices: Vec<&[u8]> = fields.iter().map(Vec::as_slice).collect();
            frame_context(&slices)
        });
        let [Ok(left), Ok(right)] = framed else {
            return Err(TestCaseError::fail("short fields must frame"));
        };
        prop_assert_eq!(unframe(&left), Some(first.clone()));
        prop_assert_eq!(unframe(&right), Some(second.clone()));
        prop_assert_eq!(first == second, left == right);
    }

    /// The seed derivation repeats for equal inputs and changes with the key material or info.
    #[test]
    fn derived_seeds_repeat(
        ikm in prop::collection::vec(any::<u8>(), 0..80),
        salt in prop::collection::vec(any::<u8>(), 0..80),
        info in prop::collection::vec(any::<u8>(), 1..40),
        other in prop::collection::vec(any::<u8>(), 1..40),
    ) {
        let seed = derive_seed(&ikm, &salt, &info)?;
        let again = derive_seed(&ikm, &salt, &info)?;
        prop_assert_eq!(seed.as_bytes(), again.as_bytes());
        let changed = derive_seed(&ikm, &salt, &other)?;
        prop_assert_eq!(other == info, changed.as_bytes() == seed.as_bytes());
        let changed = derive_seed(&other, &salt, &info)?;
        prop_assert_eq!(other == ikm, changed.as_bytes() == seed.as_bytes());
    }
}

/// The four decoded encodings, valued as their header kind bytes.
#[derive(Debug, Clone, Copy)]
enum Kind {
    Parameters = 1,
    Ciphertext = 2,
    Key = 3,
    Envelope = 4,
}

/// A key and the encodings that the mutation and tampering properties start from.
struct Sample {
    key: UserKey,
    encodings: [Vec<u8>; 4],
    unbound: [Range<usize>; 2],
}

// A fixed seed repeats the same cases in every run; the fuzz targets explore beyond them.
// Failure persistence would write regression files into the source tree.
fn config(cases: u32) -> ProptestConfig {
    ProptestConfig {
        cases,
        failure_persistence: None,
        rng_seed: RngSeed::Fixed(0x6b70_6162_6532),
        ..ProptestConfig::default()
    }
}

fn fixture() -> &'static (PublicParameters, MasterSecret) {
    static FIXTURE: OnceLock<(PublicParameters, MasterSecret)> = OnceLock::new();
    FIXTURE.get_or_init(|| setup_from_seed(&[7; 32], GENERATION).unwrap())
}

fn foreign() -> &'static [PublicParameters; 2] {
    static FOREIGN: OnceLock<[PublicParameters; 2]> = OnceLock::new();
    FOREIGN.get_or_init(|| {
        [
            setup_from_seed(&[8; 32], GENERATION).unwrap().0,
            setup_from_seed(&[7; 32], b"another generation").unwrap().0,
        ]
    })
}

// The key admits three scopes but uses only the prefix row, so the other labels stay unbound.
fn sample() -> &'static Sample {
    static SAMPLE: OnceLock<Sample> = OnceLock::new();
    SAMPLE.get_or_init(|| {
        let (parameters, master) = fixture();
        let mut rng = StdRng::from_seed([3; 32]);
        let scopes = [
            Attribute::Prefix(b"foo/".to_vec()),
            Attribute::Key(b"foo/file".to_vec()),
            Attribute::Write([9; 16]),
        ];
        let policy = Policy::new(b"bucket", &[1, 2], &scopes).unwrap();
        let mut facts = vec![Attribute::Domain(b"bucket".to_vec()), Attribute::Epoch(1)];
        facts.extend(scopes);
        let key = issue(parameters, master, &policy, &mut rng).unwrap();
        let envelope = seal(parameters, &facts, &OBJECT, CONTEXT, &mut rng).unwrap();
        let ciphertext = envelope.ciphertext.to_bytes().unwrap();
        let mut labels = Vec::new();
        for attribute in envelope.ciphertext.attributes() {
            attribute.encode(&mut labels);
        }
        let start = 37 + 4 + 37 + 2;
        let unbound = [
            start..start + labels.len(),
            start + labels.len() + 288..37 + 4 + ciphertext.len(),
        ];
        let encodings = [
            parameters.to_bytes(),
            ciphertext,
            encode_key(&key).unwrap().to_vec(),
            envelope.to_bytes().unwrap(),
        ];
        Sample {
            key,
            encodings,
            unbound,
        }
    })
}

fn domain() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(1u8..4, 1..3)
}

// Small alphabets make generated scopes and facts collide with policy labels often.
fn scope() -> impl Strategy<Value = Attribute> {
    prop_oneof![
        prop::collection::vec(0u8..4, 0..3).prop_map(Attribute::Prefix),
        prop::collection::vec(0u8..4, 0..3).prop_map(Attribute::Key),
        (0u8..4).prop_map(|byte| Attribute::Write([byte; 16])),
    ]
}

fn fact() -> impl Strategy<Value = Attribute> {
    prop_oneof![
        domain().prop_map(Attribute::Domain),
        (1u64..6).prop_map(Attribute::Epoch),
        scope(),
    ]
}

fn policy() -> impl Strategy<Value = Policy> {
    (domain(), btree_set(1u64..6, 1..4), btree_set(scope(), 0..4)).prop_map(
        |(domain, epochs, scopes)| {
            let epochs: Vec<_> = epochs.into_iter().collect();
            let scopes: Vec<_> = scopes.into_iter().collect();
            Policy::new(&domain, &epochs, &scopes).unwrap()
        },
    )
}

/// A policy with a satisfying attribute set that may hold further unrelated facts.
fn satisfied() -> impl Strategy<Value = (Policy, Vec<Attribute>)> {
    let facts = btree_set(fact(), 0..3);
    (policy(), any::<Index>(), any::<Index>(), facts).prop_map(|(policy, epoch, scope, facts)| {
        let mut facts = facts;
        facts.insert(Attribute::Domain(policy.domain.clone()));
        facts.insert(Attribute::Epoch(*epoch.get(&policy.epochs)));
        if !policy.alternatives.is_empty() {
            facts.insert(scope.get(&policy.alternatives).clone());
        }
        (policy, facts.into_iter().collect())
    })
}

/// A satisfied case with every label of one requirement removed and an unmatched fact added.
fn unsatisfied() -> impl Strategy<Value = (Policy, Vec<Attribute>)> {
    (satisfied(), 0usize..3).prop_map(|((policy, facts), missing)| {
        let groups = if policy.alternatives.is_empty() { 2 } else { 3 };
        let labels = policy.labels();
        let mut facts: Vec<_> = facts
            .into_iter()
            .filter(|fact| !(labels.contains(fact) && requirement(fact) == missing % groups))
            .collect();
        facts.push(Attribute::Key(b"unmatched".to_vec()));
        (policy, facts)
    })
}

fn requirement(attribute: &Attribute) -> usize {
    match attribute {
        Attribute::Domain(_) => 0,
        Attribute::Epoch(_) => 1,
        _ => 2,
    }
}

fn plan() -> impl Strategy<Value = Plan> {
    (
        btree_set(1u64..6, 0..3),
        btree_set(scope(), 0..3),
        any::<bool>(),
    )
}

/// A policy that meets two of the domain, epoch and scope requirements but not the missing one.
fn partial_policy(
    domain: &[u8],
    epoch: u64,
    scope: &Attribute,
    missing: usize,
    plan: &Plan,
) -> Policy {
    let (epochs, scopes, bare) = plan;
    let domain = if missing == 0 {
        [domain, &[9]].concat()
    } else {
        domain.to_vec()
    };
    let mut epochs = epochs.clone();
    if missing == 1 {
        epochs.remove(&epoch);
        epochs.insert(epoch + 10);
    } else {
        epochs.insert(epoch);
    }
    let mut scopes = scopes.clone();
    if missing == 2 {
        scopes.remove(scope);
        scopes.insert(Attribute::Write([9; 16]));
    } else if *bare {
        scopes.clear();
    } else {
        scopes.insert(scope.clone());
    }
    let epochs: Vec<_> = epochs.into_iter().collect();
    let scopes: Vec<_> = scopes.into_iter().collect();
    Policy::new(&domain, &epochs, &scopes).unwrap()
}

fn derived(key: &KemKey) -> [u8; 32] {
    *key.derive(CONTEXT).unwrap().as_bytes()
}

fn import(parameters: &PublicParameters, bytes: &[u8]) -> Result<UserKey, Error> {
    UserKey::open(parameters, bytes, |value| {
        Ok(Zeroizing::new(value.to_vec()))
    })
}

/// Decodes one encoding under the fixture parameters and returns its re-encoding if accepted.
fn decode(kind: Kind, bytes: &[u8]) -> Option<Vec<u8>> {
    let (parameters, _) = fixture();
    match kind {
        Kind::Parameters => {
            PublicParameters::from_bytes(bytes, GENERATION, &parameters.fingerprint)
                .ok()
                .map(|value| value.to_bytes())
        }
        Kind::Ciphertext => Ciphertext::from_bytes(parameters, bytes)
            .ok()
            .map(|value| value.to_bytes().unwrap()),
        Kind::Key => import(parameters, bytes)
            .ok()
            .map(|key| encode_key(&key).unwrap().to_vec()),
        Kind::Envelope => Envelope::from_bytes(parameters, bytes)
            .ok()
            .map(|value| value.to_bytes().unwrap()),
    }
}

fn split(joined: &[u8], cuts: &[Index]) -> Vec<Vec<u8>> {
    let mut cuts: Vec<_> = cuts.iter().map(|cut| cut.index(joined.len() + 1)).collect();
    cuts.sort_unstable();
    let mut fields = Vec::new();
    let mut start = 0;
    for cut in cuts.into_iter().chain([joined.len()]) {
        fields.push(joined[start..cut].to_vec());
        start = cut;
    }
    fields
}

fn unframe(bytes: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut reader = Reader(bytes);
    let count = u32::from_be_bytes(reader.array().ok()?);
    let mut fields = Vec::new();
    for _ in 0..count {
        let length = u32::from_be_bytes(reader.array().ok()?) as usize;
        fields.push(reader.take(length).ok()?.to_vec());
    }
    reader.finish().ok()?;
    Some(fields)
}

/// Encodes a ciphertext with generator base points and identity rows, without the size check.
fn blank_ciphertext(attributes: &[Attribute]) -> Vec<u8> {
    let mut bytes = header(Kind::Ciphertext as u8, &fixture().0.fingerprint);
    bytes.extend_from_slice(&(attributes.len() as u16).to_be_bytes());
    for attribute in attributes {
        attribute.encode(&mut bytes);
    }
    for _ in 0..3 {
        bytes.extend_from_slice(&G2Projective::GENERATOR.to_compressed());
    }
    for _ in 0..3 * attributes.len() {
        bytes.extend_from_slice(&G1Projective::IDENTITY.to_compressed());
    }
    bytes
}

fn blank_envelope(ciphertext: &[u8]) -> Vec<u8> {
    let mut bytes = header(Kind::Envelope as u8, &fixture().0.fingerprint);
    bytes.extend_from_slice(&(ciphertext.len() as u32).to_be_bytes());
    bytes.extend_from_slice(ciphertext);
    bytes.extend_from_slice(&[0; 12 + 48]);
    bytes
}

/// Encodes a key of this policy shape, unchecked, with generator base points and identity rows.
fn blank_key(domain: Vec<u8>, epochs: Vec<u64>, alternatives: Vec<Attribute>) -> Vec<u8> {
    let rows = 1 + epochs.len() + alternatives.len();
    let key = UserKey {
        policy: Policy {
            domain,
            epochs,
            alternatives,
        },
        base: Zeroizing::new([G2Projective::GENERATOR; 3]),
        rows: Zeroizing::new(vec![[G1Projective::IDENTITY; 3]; rows]),
        fingerprint: fixture().0.fingerprint,
    };
    encode_key(&key).unwrap().to_vec()
}

fn epochs(count: usize) -> Vec<u64> {
    (1..=count as u64).collect()
}

fn writes(count: usize) -> Vec<Attribute> {
    (0..count)
        .map(|index| Attribute::Write([index as u8; 16]))
        .collect()
}

#[test]
fn policy_boundaries() {
    let rest = MAX_ROWS - 1 - MAX_EPOCHS;
    assert!(Policy::new(b"bucket", &epochs(MAX_EPOCHS), &writes(rest)).is_ok());
    assert!(Policy::new(b"bucket", &epochs(MAX_EPOCHS), &writes(rest + 1)).is_err());
    let full = vec![1; MAX_ATTRIBUTE_BYTES];
    let over = vec![1; MAX_ATTRIBUTE_BYTES + 1];
    assert!(Policy::new(&full, &[1], &[]).is_ok());
    assert!(Policy::new(&over, &[1], &[]).is_err());
    assert!(Policy::new(b"bucket", &[1], &[Attribute::Prefix(full.clone())]).is_ok());
    assert!(Policy::new(b"bucket", &[1], &[Attribute::Prefix(over)]).is_err());
    // Labels of a full domain, one epoch, 14 full prefixes and one rest prefix fill MAX_BYTES.
    let rest = MAX_BYTES - 15 * (5 + MAX_ATTRIBUTE_BYTES) - (5 + 8) - 5;
    for (length, accepted) in [(rest, true), (rest + 1, false)] {
        let mut scopes: Vec<_> = (0..14)
            .map(|index| Attribute::Prefix(vec![index; MAX_ATTRIBUTE_BYTES]))
            .collect();
        scopes.push(Attribute::Prefix(vec![14; length]));
        assert_eq!(
            Policy::new(&full, &[1], &scopes).is_ok(),
            accepted,
            "{length}"
        );
    }
}

#[test]
fn decoder_boundaries() {
    let keys = |count: usize| -> Vec<_> {
        (0..count)
            .map(|index| Attribute::Key(vec![index as u8]))
            .collect()
    };
    assert!(decode(Kind::Ciphertext, &blank_ciphertext(&keys(MAX_ATTRIBUTES))).is_some());
    assert!(
        decode(
            Kind::Ciphertext,
            &blank_ciphertext(&keys(MAX_ATTRIBUTES + 1))
        )
        .is_none()
    );
    for (length, accepted) in [
        (MAX_ATTRIBUTE_BYTES, true),
        (MAX_ATTRIBUTE_BYTES + 1, false),
    ] {
        let bytes = blank_ciphertext(&[Attribute::Key(vec![1; length])]);
        assert_eq!(
            decode(Kind::Ciphertext, &bytes).is_some(),
            accepted,
            "{length}"
        );
        let bytes = blank_key(vec![1; length], vec![1], Vec::new());
        assert_eq!(decode(Kind::Key, &bytes).is_some(), accepted, "{length}");
    }
    let bucket = b"bucket".to_vec();
    let bytes = blank_key(bucket.clone(), epochs(MAX_EPOCHS), Vec::new());
    assert!(decode(Kind::Key, &bytes).is_some());
    let bytes = blank_key(bucket.clone(), epochs(MAX_EPOCHS + 1), Vec::new());
    assert!(decode(Kind::Key, &bytes).is_none());
    for count in [1, MAX_EPOCHS] {
        let rest = MAX_ROWS - 1 - count;
        let bytes = blank_key(bucket.clone(), epochs(count), writes(rest));
        assert!(decode(Kind::Key, &bytes).is_some(), "{count} epochs");
        let bytes = blank_key(bucket.clone(), epochs(count), writes(rest + 1));
        assert!(decode(Kind::Key, &bytes).is_none(), "{count} epochs");
    }
    let mut domain = Vec::new();
    Attribute::Domain(bucket).encode(&mut domain);
    let one = [0, 1];
    for (kind, fields) in [
        (Kind::Ciphertext, vec![&[0xff, 0xff][..]]),
        (Kind::Ciphertext, vec![&one[..], b"k", &[0xff; 4]]),
        (Kind::Envelope, vec![&[0xff; 4][..]]),
        (Kind::Key, vec![&domain[..], &[0xff, 0xff]]),
        (
            Kind::Key,
            vec![&domain[..], &one, &1u64.to_be_bytes(), &[0xff, 0xff]],
        ),
    ] {
        let mut bytes = header(kind as u8, &fixture().0.fingerprint);
        bytes.extend(fields.concat());
        assert!(decode(kind, &bytes).is_none(), "{kind:?} {bytes:x?}");
    }
}

#[test]
fn size_boundaries() {
    let (parameters, _) = fixture();
    // Sixteen key attributes: fifteen of the full attribute size and one that fills the rest.
    let fill = |size: usize| {
        let rest = size - (37 + 2 + 288 + 16 * (5 + 144)) - 15 * MAX_ATTRIBUTE_BYTES;
        let mut attributes: Vec<_> = (0..15)
            .map(|index| Attribute::Key(vec![index; MAX_ATTRIBUTE_BYTES]))
            .collect();
        attributes.push(Attribute::Key(vec![15; rest]));
        attributes
    };
    for (size, accepted) in [(MAX_BYTES, true), (MAX_BYTES + 1, false)] {
        let ciphertext = blank_ciphertext(&fill(size));
        assert_eq!(ciphertext.len(), size);
        assert_eq!(decode(Kind::Ciphertext, &ciphertext).is_some(), accepted);
        let envelope = blank_envelope(&blank_ciphertext(&fill(size - 101)));
        assert_eq!(envelope.len(), size);
        assert_eq!(decode(Kind::Envelope, &envelope).is_some(), accepted);
        let encapsulated = encapsulate(parameters, &fill(size), &mut StdRng::from_seed([3; 32]));
        assert_eq!(encapsulated.is_ok(), accepted);
        if let Ok((ciphertext, _)) = encapsulated {
            assert_eq!(ciphertext.to_bytes().unwrap().len(), size);
        }
    }
}

#[test]
fn context_boundaries() {
    let (parameters, master) = fixture();
    let full = vec![7; MAX_CONTEXT_BYTES];
    let over = vec![7; MAX_CONTEXT_BYTES + 1];
    assert_eq!(
        frame_context(&[&full[8..]]).unwrap(),
        [&[0, 0, 0, 1, 0, 0, 0x1f, 0xf8], &full[8..]].concat()
    );
    assert!(frame_context(&[&over[8..]]).is_err());
    assert!(frame_context(&[&[][..]; MAX_ATTRIBUTES]).is_ok());
    assert!(derive_seed(b"ikm", b"salt", &full).is_ok());
    assert!(derive_seed(b"ikm", b"salt", &over).is_err());
    assert!(derive_seed(b"ikm", b"salt", &[]).is_err());
    let mut rng = StdRng::from_seed([3; 32]);
    let policy = Policy::new(b"bucket", &[1], &[]).unwrap();
    let key = issue(parameters, master, &policy, &mut rng).unwrap();
    let (_, shared) = encapsulate(parameters, &policy.labels(), &mut rng).unwrap();
    assert!(shared.derive(&full).is_ok());
    assert!(shared.derive(&over).is_err());
    let envelope = seal(parameters, &policy.labels(), &OBJECT, &full, &mut rng).unwrap();
    assert_eq!(
        open(parameters, &key, &envelope, &full).unwrap().as_bytes(),
        &OBJECT
    );
    assert!(open(parameters, &key, &envelope, &over).is_err());
    assert!(seal(parameters, &policy.labels(), &OBJECT, &over, &mut rng).is_err());
    let encoded = parameters.to_bytes();
    assert!(PublicParameters::from_bytes(&encoded, &over, &parameters.fingerprint).is_err());
}
