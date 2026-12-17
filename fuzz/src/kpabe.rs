//! Fixed KP-ABE parameters, keys and valid encodings that the kpabe fuzz targets start from.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::OnceLock;

use aruna_kpabe::Error;
use aruna_kpabe::envelope::{Envelope, open, seal};
use aruna_kpabe::policy::{Attribute, Policy};
use aruna_kpabe::scheme::{
    MasterSecret, PublicParameters, UserKey, encapsulate, issue, setup_from_seed,
};
use rand::{SeedableRng, rngs::StdRng};
use zeroize::Zeroizing;

/// The setup context of the fixed parameters.
pub const GENERATION: &[u8] = b"fuzz generation";
/// The context that every fixed envelope is sealed under.
pub const CONTEXT: &[u8] = b"fuzz context";
/// The object key inside every fixed envelope.
pub const OBJECT: [u8; 32] = [5; 32];

/// Parameters, a key that opens every fixed envelope, and valid encodings for the seeds.
pub struct Fixture {
    pub parameters: PublicParameters,
    pub master: MasterSecret,
    pub key: UserKey,
    pub envelope: Envelope,
    pub keys: Vec<Vec<u8>>,
    pub ciphertexts: Vec<Vec<u8>>,
    pub envelopes: Vec<Vec<u8>>,
}

/// Builds the fixture once from fixed seeds, so every run decodes against the same values.
pub fn fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(build)
}

/// Imports a plain key encoding through an opener that only copies it.
pub fn import(parameters: &PublicParameters, bytes: &[u8]) -> Result<UserKey, Error> {
    UserKey::open(parameters, bytes, |value| {
        Ok(Zeroizing::new(value.to_vec()))
    })
}

/// Encodes a key through its sealing callback, without encryption.
pub fn encode(key: &UserKey) -> Result<Vec<u8>, Error> {
    key.seal(|bytes| Ok(bytes.to_vec()))
}

fn build() -> Fixture {
    let (parameters, master) = setup_from_seed(&[7; 32], GENERATION).expect("fixed setup");
    let mut rng = StdRng::from_seed([3; 32]);
    let scopes = [
        Attribute::Prefix(b"foo/".to_vec()),
        Attribute::Key(b"foo/file".to_vec()),
        Attribute::Write([9; 16]),
    ];
    let domain = Attribute::Domain(b"bucket".to_vec());
    let sets = [
        vec![domain.clone(), Attribute::Epoch(1), scopes[0].clone()],
        [vec![domain, Attribute::Epoch(2)], scopes.to_vec()].concat(),
    ];
    let policies = [
        Policy::new(b"bucket", &[1, 2], &scopes).expect("fixed policy"),
        Policy::new(b"bucket", &[1], &[]).expect("fixed policy"),
    ];
    let mut keys = Vec::new();
    for policy in &policies {
        let key = issue(&parameters, &master, policy, &mut rng).expect("fixed key");
        keys.push(key);
    }
    let mut ciphertexts = Vec::new();
    let mut sealed = Vec::new();
    for facts in &sets {
        let (ciphertext, _) = encapsulate(&parameters, facts, &mut rng).expect("fixed set");
        ciphertexts.push(ciphertext.to_bytes().expect("fixed ciphertext"));
        let envelope = seal(&parameters, facts, &OBJECT, CONTEXT, &mut rng).expect("fixed set");
        sealed.push(envelope);
    }
    let encoded = keys
        .iter()
        .map(|key| encode(key).expect("fixed key"))
        .collect();
    let envelopes: Vec<Vec<u8>> = sealed
        .iter()
        .map(|envelope| envelope.to_bytes().expect("fixed envelope"))
        .collect();
    // Positive control at every start: each fixed envelope opens to the object key from its
    // bytes, so the envelope target keeps a known answer even when the seed files are stale.
    for bytes in &envelopes {
        let envelope = Envelope::from_bytes(&parameters, bytes).expect("a fixed envelope decodes");
        let object =
            open(&parameters, &keys[0], &envelope, CONTEXT).expect("a fixed envelope opens");
        assert_eq!(object.as_bytes(), &OBJECT, "a fixed envelope lost its key");
    }
    Fixture {
        parameters,
        master,
        key: keys.swap_remove(0),
        envelope: sealed.swap_remove(0),
        keys: encoded,
        ciphertexts,
        envelopes,
    }
}
