//! Property tests of KEM correctness, soundness, collusion, encodings, determinism and limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use alloc::{collections::BTreeSet, vec, vec::Vec};
use core::ops::Range;
use std::sync::OnceLock;

use aes_gcm_core::{Aes256Gcm, KeyInit, aead::AeadInOut};
use bls12_381_plus::{G1Projective, G2Projective, Scalar};
use proptest::collection::btree_set;
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::RngSeed;
use rand::{SeedableRng, rngs::StdRng};
use rand_core::{TryCryptoRng, TryRng};
use zeroize::Zeroizing;

use crate::crypto::{derive_key, fingerprint, oracle};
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
        wrong_fingerprint in any::<[u8; 32]>(),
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
        for (other, other_master) in foreign() {
            prop_assert!(open(other, &key, &envelope, CONTEXT).is_err());
            prop_assert!(decapsulate(other, &key, &envelope.ciphertext).is_err());
            prop_assert!(Envelope::from_bytes(other, &bytes).is_err());
            prop_assert!(import(other, &encoded).is_err());
            prop_assert!(issue(other, master, &policy, &mut rng).is_err());
            // The foreign key and ciphertext work together, so each mismatch below is the only one.
            let foreign_key = issue(other, other_master, &policy, &mut rng)?;
            let (foreign_ciphertext, _) = encapsulate(other, &facts, &mut rng)?;
            prop_assert!(decapsulate(other, &foreign_key, &foreign_ciphertext).is_ok());
            prop_assert!(decapsulate(parameters, &foreign_key, &envelope.ciphertext).is_err());
            prop_assert!(decapsulate(parameters, &key, &foreign_ciphertext).is_err());
        }
        let encoded = parameters.to_bytes();
        if wrong_fingerprint != parameters.fingerprint {
            let refused = PublicParameters::from_bytes(&encoded, GENERATION, &wrong_fingerprint);
            prop_assert!(refused.is_err());
        }
        if context != GENERATION {
            let refused = PublicParameters::from_bytes(&encoded, &context, &parameters.fingerprint);
            prop_assert!(refused.is_err());
        }
    }
}

proptest! {
    #![proptest_config(config(8))]

    /// The same seed and inputs give the same keys, ciphertexts, KEM keys and envelopes,
    /// and another seed with the same inputs changes every one of them.
    #[test]
    fn issue_follows_seed(
        (policy, facts) in satisfied(),
        seed in any::<[u8; 32]>(),
        other in any::<[u8; 32]>(),
    ) {
        prop_assume!(seed != other);
        let (parameters, master) = fixture();
        let run = |seed: [u8; 32]| -> Result<_, Error> {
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
        let first = run(seed)?;
        prop_assert_eq!(&first, &run(seed)?);
        let changed = run(other)?;
        prop_assert_ne!(&first.0, &changed.0);
        prop_assert_ne!(&first.1, &changed.1);
        prop_assert_ne!(&first.2, &changed.2);
        prop_assert_ne!(&first.3, &changed.3);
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

    /// A changed envelope byte never opens to another object key. Only a change in the attribute
    /// labels or in a row the key does not select may still open, as the sealed key binds
    /// neither; a change anywhere else, a selected row included, refuses.
    #[test]
    fn bound_bytes_refuse(position in any::<Index>(), mask in 1u8..) {
        let (parameters, _) = fixture();
        let sample = sample();
        let mut bytes = sample.encodings[Kind::Envelope as usize - 1].clone();
        let position = position.index(bytes.len());
        bytes[position] ^= mask;
        let opened = Envelope::from_bytes(parameters, &bytes)
            .and_then(|envelope| open(parameters, &sample.key, &envelope, CONTEXT));
        let unbound = sample.unbound.iter().any(|range| range.contains(&position));
        if let Ok(object) = opened {
            prop_assert!(unbound, "a change at byte {} opened", position);
            prop_assert_eq!(object.as_bytes(), &OBJECT);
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

    /// Malformed input is refused without a panic: random bytes, with or without a valid header,
    /// are shorter than a valid encoding or hold no valid group elements. The round-trip and
    /// mutation properties cover accepted input.
    #[test]
    fn malformed_bytes_refused(
        kind in prop::sample::select(&KINDS[..]),
        framed in any::<bool>(),
        raw in prop::collection::vec(any::<u8>(), 0..439),
    ) {
        let mut bytes = Vec::new();
        if framed {
            bytes = header(kind as u8, &fixture().0.fingerprint);
        }
        bytes.extend_from_slice(&raw);
        prop_assert!(decode(kind, &bytes).is_none());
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

/// A key and the encodings that the mutation and tampering properties start from, with the
/// envelope ranges that open does not bind, the rows the key selects and the base points.
struct Sample {
    key: UserKey,
    encodings: [Vec<u8>; 4],
    unbound: Vec<Range<usize>>,
    selected: Vec<Range<usize>>,
    base: Range<usize>,
}

/// Entropy that refuses the 12-byte nonce request and records the length of every request.
struct NonceFailure {
    inner: StdRng,
    requests: Vec<usize>,
}

impl TryRng for NonceFailure {
    type Error = Error;

    fn try_next_u32(&mut self) -> Result<u32, Error> {
        Ok(self.inner.next_u32())
    }

    fn try_next_u64(&mut self) -> Result<u64, Error> {
        Ok(self.inner.next_u64())
    }

    fn try_fill_bytes(&mut self, bytes: &mut [u8]) -> Result<(), Error> {
        self.requests.push(bytes.len());
        if bytes.len() == 12 {
            return Err(Error);
        }
        self.inner.fill_bytes(bytes);
        Ok(())
    }
}

impl TryCryptoRng for NonceFailure {}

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

fn foreign() -> &'static [(PublicParameters, MasterSecret); 2] {
    static FOREIGN: OnceLock<[(PublicParameters, MasterSecret); 2]> = OnceLock::new();
    FOREIGN.get_or_init(|| {
        [
            setup_from_seed(&[8; 32], GENERATION).unwrap(),
            setup_from_seed(&[7; 32], b"another generation").unwrap(),
        ]
    })
}

// The key admits three scopes but selects only the prefix row, so the key and write rows and
// all labels stay unbound.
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
        let base = start + labels.len();
        let row = |index: usize| base + 288 + 144 * index..base + 288 + 144 * (index + 1);
        let attributes = envelope.ciphertext.attributes();
        let chosen: Vec<_> = key.policy.select(attributes).unwrap();
        let (selected, unselected): (Vec<_>, Vec<_>) = (0..attributes.len())
            .partition(|index| chosen.iter().any(|(_, attribute)| attribute == index));
        let mut unbound = Vec::with_capacity(1 + unselected.len());
        unbound.push(start..base);
        unbound.extend(unselected.into_iter().map(row));
        let encodings = [
            parameters.to_bytes(),
            ciphertext,
            encode_key(&key).unwrap().to_vec(),
            envelope.to_bytes().unwrap(),
        ];
        // Positive control: the unchanged envelope opens, so each refusal comes from a change.
        let unchanged = Envelope::from_bytes(parameters, &encodings[3]).unwrap();
        let opened = open(parameters, &key, &unchanged, CONTEXT).unwrap();
        assert_eq!(opened.as_bytes(), &OBJECT);
        Sample {
            key,
            encodings,
            unbound,
            selected: selected.into_iter().map(row).collect(),
            base: base..base + 288,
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

/// Encodes a ciphertext with generator base points and rows, without the size check.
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
        bytes.extend_from_slice(&G1Projective::GENERATOR.to_compressed());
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

/// Encodes a key of this policy shape, unchecked, with generator base points and rows.
fn blank_key(domain: Vec<u8>, epochs: Vec<u64>, alternatives: Vec<Attribute>) -> Vec<u8> {
    let rows = 1 + epochs.len() + alternatives.len();
    let key = UserKey {
        policy: Policy {
            domain,
            epochs,
            alternatives,
        },
        base: Zeroizing::new([G2Projective::GENERATOR; 3]),
        rows: Zeroizing::new(vec![[G1Projective::GENERATOR; 3]; rows]),
        fingerprint: fixture().0.fingerprint,
    };
    encode_key(&key).unwrap().to_vec()
}

/// Seals the object key as `seal` does, but without its context length check.
fn unchecked_seal(facts: &[Attribute], context: &[u8]) -> Envelope {
    let (parameters, _) = fixture();
    let mut rng = StdRng::from_seed([5; 32]);
    let (ciphertext, shared) = encapsulate(parameters, facts, &mut rng).unwrap();
    let key = derive_key(&shared.0, context).unwrap();
    let cipher = Aes256Gcm::new_from_slice(&key[..]).unwrap();
    let nonce = [0; 12];
    let mut sealed = [0; 48];
    sealed[..32].copy_from_slice(&OBJECT);
    let tag = cipher
        .encrypt_inout_detached((&nonce).into(), context, sealed[..32].as_mut().into())
        .unwrap();
    sealed[32..].copy_from_slice(&tag);
    Envelope {
        ciphertext,
        nonce,
        sealed,
    }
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
fn noncanonical_keys_refused() {
    let bucket = || b"bucket".to_vec();
    let prefix = Attribute::Prefix(b"a".to_vec());
    let key = Attribute::Key(b"a".to_vec());
    // Positive control: the canonical form of the same shape imports.
    let canonical = blank_key(bucket(), vec![1, 2], vec![prefix.clone(), key.clone()]);
    assert!(decode(Kind::Key, &canonical).is_some());
    let cases = [
        (bucket(), vec![2, 1], vec![prefix.clone()]),
        (bucket(), vec![1, 1], vec![prefix.clone()]),
        (bucket(), vec![0], vec![prefix.clone()]),
        (bucket(), vec![1], vec![key, prefix.clone()]),
        (bucket(), vec![1], vec![prefix.clone(), prefix.clone()]),
        (
            bucket(),
            vec![1],
            vec![Attribute::Domain(b"other".to_vec())],
        ),
        (bucket(), vec![1], vec![Attribute::Epoch(2)]),
        (Vec::new(), vec![1], vec![prefix]),
    ];
    for (index, (domain, epochs, scopes)) in cases.into_iter().enumerate() {
        let bytes = blank_key(domain, epochs, scopes);
        assert!(decode(Kind::Key, &bytes).is_none(), "case {index}");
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
    assert!(seal(parameters, &policy.labels(), &OBJECT, &full, &mut rng).is_ok());
    assert!(seal(parameters, &policy.labels(), &OBJECT, &over, &mut rng).is_err());
    // Each envelope is sealed under its own context, so only the length can refuse.
    let fits = unchecked_seal(&policy.labels(), &full);
    let opened = open(parameters, &key, &fits, &full).unwrap();
    assert_eq!(opened.as_bytes(), &OBJECT);
    let beyond = unchecked_seal(&policy.labels(), &over);
    assert!(open(parameters, &key, &beyond, &over).is_err());
    // Each parameter set carries the fingerprint of its own context, for the same reason.
    let (limit, _) = setup_from_seed(&[7; 32], &full).unwrap();
    assert!(PublicParameters::from_bytes(&limit.to_bytes(), &full, &limit.fingerprint).is_ok());
    let mut longer = limit.clone();
    longer.fingerprint = fingerprint(&over, &limit.body()).unwrap();
    let encoded = longer.to_bytes();
    assert!(PublicParameters::from_bytes(&encoded, &over, &longer.fingerprint).is_err());
}

#[test]
fn selected_rows_bind() {
    let (parameters, _) = fixture();
    let sample = sample();
    assert_eq!(sample.selected.len(), 3, "domain, epoch and prefix rows");
    let rows = sample
        .selected
        .iter()
        .flat_map(|range| range.clone().step_by(48));
    // A flipped sign bit decodes as the negated point, so open itself must refuse the change.
    for start in rows.chain(sample.base.clone().step_by(96)) {
        let mut bytes = sample.encodings[Kind::Envelope as usize - 1].clone();
        bytes[start] ^= 0x20;
        let envelope = Envelope::from_bytes(parameters, &bytes).unwrap();
        let opened = open(parameters, &sample.key, &envelope, CONTEXT);
        assert!(opened.is_err(), "point at byte {start}");
    }
}

#[test]
fn full_key_opens() {
    // A key at the row limit selects its last epoch, `u64::MAX`, and its last scope.
    let (parameters, master) = fixture();
    let mut rng = StdRng::from_seed([4; 32]);
    let mut admitted = epochs(MAX_EPOCHS - 1);
    admitted.push(u64::MAX);
    let scopes = writes(MAX_ROWS - 1 - MAX_EPOCHS);
    let policy = Policy::new(b"bucket", &admitted, &scopes).unwrap();
    let key = issue(parameters, master, &policy, &mut rng).unwrap();
    assert_eq!(key.rows.len(), MAX_ROWS);
    let last = scopes.last().unwrap().clone();
    let facts = [
        Attribute::Domain(b"bucket".to_vec()),
        Attribute::Epoch(u64::MAX),
        last,
    ];
    let envelope = seal(parameters, &facts, &OBJECT, CONTEXT, &mut rng).unwrap();
    let opened = open(parameters, &key, &envelope, CONTEXT).unwrap();
    assert_eq!(opened.as_bytes(), &OBJECT);
}

#[test]
fn row_scalars_fresh() {
    // Rows with equal matrix rows differ only by their own blinding scalar in the third point.
    let (parameters, master) = fixture();
    let scopes = [
        Attribute::Prefix(b"a".to_vec()),
        Attribute::Key(b"a".to_vec()),
    ];
    let policy = Policy::new(b"bucket", &[1, 2], &scopes).unwrap();
    let key = issue(parameters, master, &policy, &mut StdRng::from_seed([4; 32])).unwrap();
    assert_ne!(key.rows[1][2], key.rows[2][2], "epoch rows");
    assert_ne!(key.rows[3][2], key.rows[4][2], "scope rows");
}

#[test]
fn scalar_pairs_differ() {
    // Without the master scalars, each base pair is the generator times its two random scalars.
    let (parameters, master) = fixture();
    let mut rng = StdRng::from_seed([4; 32]);
    let policy = Policy::new(b"bucket", &[1], &[]).unwrap();
    let key = issue(parameters, master, &policy, &mut rng).unwrap();
    let (ciphertext, _) = encapsulate(parameters, &policy.labels(), &mut rng).unwrap();
    let inverse = |index: usize| Option::<Scalar>::from(master.scalars[index].invert()).unwrap();
    assert_ne!(key.base[0] * inverse(2), key.base[1] * inverse(3), "issue");
    assert_ne!(
        ciphertext.base[0] * inverse(0),
        ciphertext.base[1] * inverse(1),
        "encapsulate"
    );
}

#[test]
fn oracle_separates_inputs() {
    // Each input changes the point: fingerprint, label or column, label type, coordinate and
    // component.
    let prefix = Attribute::Prefix(b"x".to_vec());
    let key = Attribute::Key(b"x".to_vec());
    let inputs = [(Some(&prefix), 0), (Some(&key), 0), (None, 2), (None, 3)];
    let mut points = BTreeSet::new();
    for setup in [&fixture().0, &foreign()[0].0] {
        for (label, column) in inputs {
            for coordinate in 0..3 {
                for component in 0..2 {
                    let point = oracle(&setup.fingerprint, label, column, coordinate, component);
                    points.insert(point.unwrap().to_compressed());
                }
            }
        }
    }
    assert_eq!(points.len(), 2 * 4 * 6);
}

#[test]
fn relabeled_scope_refused() {
    // Rows issued for `Prefix(x)` and relabelled `Key(x)` do not open an envelope for `Key(x)`.
    let (parameters, master) = fixture();
    let mut rng = StdRng::from_seed([4; 32]);
    let name = b"x".to_vec();
    let scoped = |scope: Attribute| Policy::new(b"bucket", &[1], &[scope]).unwrap();
    let prefix = scoped(Attribute::Prefix(name.clone()));
    let issued = issue(parameters, master, &prefix, &mut rng).unwrap();
    let relabeled = UserKey {
        policy: scoped(Attribute::Key(name.clone())),
        base: Zeroizing::new(*issued.base),
        rows: Zeroizing::new(issued.rows.to_vec()),
        fingerprint: issued.fingerprint,
    };
    let honest = issue(parameters, master, &relabeled.policy, &mut rng).unwrap();
    let facts = [
        Attribute::Domain(b"bucket".to_vec()),
        Attribute::Epoch(1),
        Attribute::Key(name),
    ];
    let envelope = seal(parameters, &facts, &OBJECT, CONTEXT, &mut rng).unwrap();
    assert!(open(parameters, &relabeled, &envelope, CONTEXT).is_err());
    // Positive control: an honest key for `Key(x)` opens the same envelope.
    let opened = open(parameters, &honest, &envelope, CONTEXT).unwrap();
    assert_eq!(opened.as_bytes(), &OBJECT);
}

#[test]
fn seed_vectors() {
    // RFC 5869 cases A.1 and A.2; a 32-byte seed is the first 32 bytes of their output.
    type Case = (Vec<u8>, Vec<u8>, Vec<u8>, &'static str);
    let cases: [Case; 2] = [
        (
            vec![0x0b; 22],
            (0x00..0x0d).collect(),
            (0xf0..0xfa).collect(),
            "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf",
        ),
        (
            (0x00..0x50).collect(),
            (0x60..0xb0).collect(),
            (0xb0..=0xff).collect(),
            "b11e398dc80327a1c8e7f78c596a49344f012eda2d4efad8a050cc4c19afa97c",
        ),
    ];
    for (ikm, salt, info, expected) in cases {
        let seed = derive_seed(&ikm, &salt, &info).unwrap();
        assert_eq!(hex::encode(seed.as_bytes()), expected);
    }
}

#[test]
fn nonce_entropy_fails() {
    let (parameters, _) = fixture();
    let mut entropy = NonceFailure {
        inner: StdRng::from_seed([3; 32]),
        requests: Vec::new(),
    };
    let facts = [Attribute::Domain(b"bucket".to_vec()), Attribute::Epoch(1)];
    assert!(seal(parameters, &facts, &OBJECT, CONTEXT, &mut entropy).is_err());
    // Two 64-byte scalar draws show that encapsulation finished before the nonce was refused.
    assert_eq!(entropy.requests, [64, 64, 12]);
}
