//! Fuzzes envelope decoding and opens every accepted envelope with the fixed kpabe key.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_fuzz::kpabe::{CONTEXT, OBJECT, fixture};
use aruna_kpabe::envelope::{Envelope, open};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let fixture = fixture();
    let Ok(envelope) = Envelope::from_bytes(&fixture.parameters, data) else {
        return;
    };
    let encoded = envelope
        .to_bytes()
        .expect("an accepted envelope re-encodes");
    assert_eq!(encoded, data, "an accepted envelope is not canonical");
    if let Ok(object) = open(&fixture.parameters, &fixture.key, &envelope, CONTEXT) {
        assert_eq!(
            object.as_bytes(),
            &OBJECT,
            "an envelope opened to another object key"
        );
    }
});
