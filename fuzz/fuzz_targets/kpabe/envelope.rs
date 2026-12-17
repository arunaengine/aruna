//! Fuzzes envelope decoding and opens every accepted envelope with the fixed kpabe key.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_fuzz::kpabe::{CONTEXT, OBJECT, fixture};
use aruna_kpabe::envelope::{Envelope, open};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let fixture = fixture();
    // Seal accepts any object key, so only the fixed envelopes have a known one.
    let known = fixture.envelopes.iter().any(|bytes| bytes == data);
    let Ok(envelope) = Envelope::from_bytes(&fixture.parameters, data) else {
        assert!(!known, "a fixed envelope did not decode");
        return;
    };
    let encoded = envelope
        .to_bytes()
        .expect("an accepted envelope re-encodes");
    assert_eq!(encoded, data, "an accepted envelope is not canonical");
    let opened = open(&fixture.parameters, &fixture.key, &envelope, CONTEXT);
    if known {
        let object = opened.expect("a fixed envelope opens with the fixed key");
        assert_eq!(object.as_bytes(), &OBJECT, "a fixed envelope lost its key");
    }
});
