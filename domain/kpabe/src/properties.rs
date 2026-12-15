//! Property tests of KEM correctness, soundness, collusion, encodings, determinism and limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use alloc::{collections::BTreeSet, vec, vec::Vec};
use std::sync::OnceLock;

use proptest::collection::btree_set;
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::RngSeed;
use rand::{SeedableRng, rngs::StdRng};
use zeroize::Zeroizing;

use crate::encoding::encode_key;
use crate::envelope::{Envelope, open, seal};
use crate::policy::{Attribute, Policy};
use crate::scheme::{
    KemKey, MasterSecret, PublicParameters, UserKey, decapsulate, encapsulate, issue,
    setup_from_seed,
};
use crate::*;

const CONTEXT: &[u8] = b"property context";
const GENERATION: &[u8] = b"bucket generation";
const OBJECT: [u8; 32] = [5; 32];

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
