//! Fuzzes policy construction against a model of its rules, and checks that small keys
//! decapsulate exactly the attribute sets that satisfy their policy.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use std::collections::BTreeSet;

use arbitrary::Arbitrary;
use aruna_fuzz::kpabe::{CONTEXT, fixture};
use aruna_kpabe::policy::{Attribute, Policy};
use aruna_kpabe::scheme::{KemKey, decapsulate, encapsulate, issue};
use aruna_kpabe::{MAX_ATTRIBUTE_BYTES, MAX_BYTES, MAX_EPOCHS, MAX_ROWS};
use libfuzzer_sys::fuzz_target;
use rand::{SeedableRng, rngs::StdRng};

// Issuing and decapsulating cost several pairings, so only small policies and sets reach them.
const SMALL: usize = 4;

fuzz_target!(|input: Input| {
    let alternatives: Vec<_> = input.alternatives.iter().map(Label::attribute).collect();
    let policy = Policy::new(&input.domain, &input.epochs, &alternatives);
    let expected = admitted(&input.domain, &input.epochs, &alternatives);
    assert_eq!(
        policy.is_ok(),
        expected,
        "policy admission disagrees with the model"
    );
    let Ok(policy) = policy else {
        return;
    };
    let labels = policy.labels();
    assert!(
        labels.windows(2).all(|pair| pair[0] < pair[1]),
        "labels are not canonical"
    );
    let epochs: Vec<_> = labels
        .iter()
        .filter_map(|label| match label {
            Attribute::Epoch(epoch) => Some(*epoch),
            _ => None,
        })
        .collect();
    let scopes = &labels[1 + epochs.len()..];
    assert_eq!(
        Policy::new(&input.domain, &epochs, scopes),
        Ok(policy.clone())
    );
    if labels.len() > SMALL {
        return;
    }
    let fixture = fixture();
    let mut rng = StdRng::from_seed([4; 32]);
    let key = issue(&fixture.parameters, &fixture.master, &policy, &mut rng)
        .expect("a small admitted policy issues");
    // Random facts rarely satisfy a policy, so a set taken from its own labels must always open.
    let mut satisfying = vec![labels[0].clone(), Attribute::Epoch(epochs[0])];
    satisfying.extend(scopes.first().cloned());
    let (ciphertext, shared) = encapsulate(&fixture.parameters, &satisfying, &mut rng)
        .expect("a satisfying set encapsulates");
    let recovered =
        decapsulate(&fixture.parameters, &key, &ciphertext).expect("a satisfying set decapsulates");
    assert_eq!(
        derived(&recovered),
        derived(&shared),
        "a satisfying set recovered another key"
    );
    let facts: Vec<_> = input.facts.iter().map(Label::attribute).collect();
    if facts.len() > SMALL {
        return;
    }
    let Ok((ciphertext, shared)) = encapsulate(&fixture.parameters, &facts, &mut rng) else {
        return;
    };
    let recovered = decapsulate(&fixture.parameters, &key, &ciphertext);
    let satisfied = satisfies(&labels, ciphertext.attributes());
    assert_eq!(
        recovered.is_ok(),
        satisfied,
        "decapsulation disagrees with the policy"
    );
    if let Ok(recovered) = recovered {
        assert_eq!(
            derived(&recovered),
            derived(&shared),
            "a satisfied policy recovered another key"
        );
    }
});

/// Structured input: a policy shape and an attribute set to encapsulate to.
#[derive(Debug, Arbitrary)]
struct Input {
    domain: Vec<u8>,
    epochs: Vec<u64>,
    alternatives: Vec<Label>,
    facts: Vec<Label>,
}

/// A copy of the attribute variants, since the crate type does not implement `Arbitrary`.
#[derive(Debug, Arbitrary)]
enum Label {
    Domain(Vec<u8>),
    Epoch(u64),
    Prefix(Vec<u8>),
    Key(Vec<u8>),
    Write([u8; 16]),
}

impl Label {
    fn attribute(&self) -> Attribute {
        match self {
            Self::Domain(value) => Attribute::Domain(value.clone()),
            Self::Epoch(value) => Attribute::Epoch(*value),
            Self::Prefix(value) => Attribute::Prefix(value.clone()),
            Self::Key(value) => Attribute::Key(value.clone()),
            Self::Write(value) => Attribute::Write(*value),
        }
    }
}

/// The policy rules restated from the crate documentation and limits.
fn admitted(domain: &[u8], epochs: &[u64], alternatives: &[Attribute]) -> bool {
    let scopes_valid = alternatives.iter().all(|alternative| match alternative {
        Attribute::Prefix(value) | Attribute::Key(value) => value.len() <= MAX_ATTRIBUTE_BYTES,
        Attribute::Write(_) => true,
        Attribute::Domain(_) | Attribute::Epoch(_) => false,
    });
    let scope_bytes: usize = alternatives
        .iter()
        .map(|alternative| match alternative {
            Attribute::Prefix(value) | Attribute::Key(value) => 5 + value.len(),
            _ => 5 + 16,
        })
        .sum();
    let label_bytes = 5 + domain.len() + (5 + 8) * epochs.len() + scope_bytes;
    !domain.is_empty()
        && domain.len() <= MAX_ATTRIBUTE_BYTES
        && !epochs.is_empty()
        && epochs.len() <= MAX_EPOCHS
        && !epochs.contains(&0)
        && epochs.iter().collect::<BTreeSet<_>>().len() == epochs.len()
        && scopes_valid
        && alternatives.iter().collect::<BTreeSet<_>>().len() == alternatives.len()
        && 1 + epochs.len() + alternatives.len() <= MAX_ROWS
        && label_bytes <= MAX_BYTES
}

/// A domain, one admitted epoch and, when the policy names scopes, one admitted scope.
fn satisfies(labels: &[Attribute], facts: &[Attribute]) -> bool {
    let (epochs, scopes): (Vec<_>, Vec<_>) = labels[1..]
        .iter()
        .partition(|label| matches!(label, Attribute::Epoch(_)));
    facts.contains(&labels[0])
        && epochs.iter().any(|label| facts.contains(label))
        && (scopes.is_empty() || scopes.iter().any(|label| facts.contains(label)))
}

fn derived(key: &KemKey) -> [u8; 32] {
    *key.derive(CONTEXT).expect("a KEM key derives").as_bytes()
}
