//! Fuzzes DHT requests and responses and feeds them through the DHT state machine.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_p2p::fuzzing::dht;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    dht(data);
});
