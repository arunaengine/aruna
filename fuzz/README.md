<!-- How to list, run and add the cargo fuzz targets, and how to reproduce a crash. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Fuzz targets

libFuzzer targets for decoders of untrusted input, built with `cargo fuzz` on the pinned nightly
toolchain. This crate is a workspace of its own with its own lockfile. The `Fuzz` workflow runs
every target for five minutes each week and on manual dispatch.

Run the commands below from the repository root. They need the cargo-fuzz version of the
workflow: `cargo install cargo-fuzz --version 0.13.2 --locked`.

## Targets

| Target | Input and checks |
| --- | --- |
| `kpabe_ciphertext` | KEM ciphertext bytes: an accepted one re-encodes to the same bytes and is decapsulated with a fixed key |
| `kpabe_envelope` | Envelope bytes: an accepted one re-encodes to the same bytes and is opened with a fixed key; the fixed seed envelopes must open to the fixed object key |
| `kpabe_parameters` | Public parameter bytes: an accepted one re-encodes to the same bytes |
| `kpabe_policy` | Structured policy and attribute set: admission matches a model of the policy rules; small keys decapsulate a set built from their own labels and exactly the satisfying input sets |
| `kpabe_user_key` | Plain user key bytes: an accepted one re-encodes to the same bytes and opens only to the fixed object key |
| `nfs_arguments` | One operation number byte and its arguments: an accepted operation holds no more variable bytes than it read; attribute values go through decoding |
| `nfs_call` | RPC call record: the canonical form of an accepted call, credential re-encoded and verifier body dropped, is no longer and parses to the same call |
| `nfs_compound` | COMPOUND body on the engine with the in-memory backend: without a session at most one operation runs and the backend stays unchanged; behind a new session's SEQUENCE a retry returns the cached reply or an error |
| `nfs_filehandle` | Filehandle bytes: an accepted handle seals back to the same bytes; a handle built from the input seals and opens to itself |
| `nfs_record` | Record marking: an accepted record re-frames and reads back to the same record; one fragment re-frames to the same bytes |
| `peer_dht` | A two-byte length, a DHT request and a response: each accepted one re-encodes no longer and stays fixed; a state machine serves the request and gets the response for its RPCs, and its answers stay within the bounds peers enforce |
| `peer_frame` | Shard stream frames, a request and then response pages, and ALPN names: accepted ones round trip |
| `peer_metadata` | Metadata transport frame, read as the inbound reader reads it: an accepted message re-encodes to a frame that decodes to the same message |
| `s3_checksum` | Request headers and body: an accepted digest has its algorithm's length and is the canonical base64 of its header; headers computed from the body validate |
| `s3_query` | Request target and headers: the query token guard never refuses a request without a query token and always refuses two or a query and a header token; a request token comes only from a request with exactly one |
| `smb_frame` | Direct TCP frame: an accepted frame and its compound re-encode to the same bytes; every element is decoded as a header and a request |
| `smb_header` | SMB2 header bytes: an accepted header re-encodes to the same bytes, reserved bytes zeroed |
| `smb_ntlm` | NTLM message: answered as a NEGOTIATE and decoded as an AUTHENTICATE, whose names fit the input and which verifies under a required MIC only with a MIC |
| `smb_request` | SMB2 request: the parser of its header command; buffers fit the message, names re-encode as UTF-16 and paths join back |
| `smb_spnego` | Client security token: decoded fields fit the input; a NegTokenResp re-encodes no longer and decodes to the same token |
| `smb_transform` | Transform packet: its header re-encodes, it is opened with fixed keys, and any message seals, opens, signs and verifies |

`src/` holds the fixtures and seed builders of one area each, such as `src/kpabe.rs`. The
protocol targets call the entry points of the crate they fuzz, `aruna_smb::fuzzing` for
example: a module that only exists when cargo fuzz builds with `--cfg fuzzing`.

Each protocol area is a feature of this crate, and all of them are on by default. Build the
kpabe targets alone, without the protocol crates, with `--no-default-features`:

```bash
cargo +nightly-2026-12-14 fuzz run --no-default-features --debug-assertions kpabe_envelope
```

## List and run

```bash
cargo +nightly-2026-12-14 fuzz list
mkdir -p fuzz/corpus/kpabe_envelope
cargo +nightly-2026-12-14 fuzz run --debug-assertions kpabe_envelope fuzz/corpus/kpabe_envelope \
  fuzz/seeds/kpabe_envelope -- -max_total_time=60
```

`--debug-assertions` keeps overflow checks on, as in the workflow; cargo fuzz 0.13.2 already turns
them on unless `-O` is given. libFuzzer writes new inputs to the first corpus folder and only reads
the others. A run without corpus folders uses `fuzz/corpus/<target>` alone.

## Seeds

`seeds/<target>/` holds a few valid encodings, so a run starts beyond the header and point
checks. They come from the fixed fixtures; regenerate them after an encoding change:

```bash
cargo run --manifest-path fuzz/Cargo.toml --example seeds
```

Pull requests fail when the committed kpabe seeds differ from what this writes.

## Add a target

1. Write `fuzz_targets/<area>/<name>.rs` with `#![no_main]` and one `fuzz_target!`. A decoder
   that is private to its crate gets an entry function in that crate's `src/fuzzing.rs`.
2. Add a `[[bin]]` entry named `<area>_<name>` to `Cargo.toml` with `test = false`, `doc = false`
   and `bench = false`, and `required-features` naming the area's feature.
3. Put fixtures and seed builders that several targets share in `src/<area>.rs`.
4. Add seeds under `seeds/<area>_<name>/` when valid inputs are hard to reach from scratch.

## Reproduce a crash

A failing run writes the input to `fuzz/artifacts/<target>/`, and the workflow uploads that folder
as the `fuzz-artifacts` artifact. Replay and shrink it with:

```bash
cargo +nightly-2026-12-14 fuzz run --debug-assertions <target> fuzz/artifacts/<target>/<crash file>
cargo +nightly-2026-12-14 fuzz tmin --debug-assertions <target> fuzz/artifacts/<target>/<crash file>
```

Keep the fixed input as a deterministic regression test in the crate that owns the decoder.
