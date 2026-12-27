<!-- Contributor guide: where to report issues and how to work on the code. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Contributing

Thanks for your interest in contributing to Aruna. Please follow our
[Code of Conduct](CODE_OF_CONDUCT.md).

## Report issues and ideas

Open a [GitHub issue](https://github.com/arunaengine/aruna/issues) to report bugs or propose
features. Report a vulnerability as [SECURITY.md](SECURITY.md) describes.

## Before you start

- Start with an issue or a draft PR for larger changes so we can align on the approach first.
- Automated contributors need explicit permission before publishing an issue or PR.
- Read [REPO_STRUCTURE.md](REPO_STRUCTURE.md) to see where new code belongs and how the request and
  startup paths flow end to end.
- Read the root [STYLE.md](STYLE.md) for all naming, folder, comment, and fixture rules (the folder
  threshold, shared-prefix exception, term limits, and hoisting). Follow it directly instead of
  keeping a local copy.
- A change to a stored row shape, a key layout or a keyspace rewrites the recorded sample rows; see
  "Add a persisted record" in [REPO_STRUCTURE.md](REPO_STRUCTURE.md).

### Where behavior lives

| Behavior | Location |
| --- | --- |
| Bucket, object, multipart and access operations | `domain/ops-data/src/s3/<family>/` |
| Routes | `frontends/api-{access,storage,metadata,work}/src/routes/` |
| Records | `domain/core/src/structs/{placement,identity,storage,execution}/` |
| Effect adapters | `runtime/runner/src/effect_adapters/` |

See [REPO_STRUCTURE.md](REPO_STRUCTURE.md) for the full map.

## Toolchains

- Builds use stable Rust `1.100.1`, pinned in `rust-toolchain.toml`.
- Formatting and linting use `nightly-2026-12-14`. Install it if needed:

  ```bash
  rustup toolchain install nightly-2026-12-14 -c rustfmt -c clippy
  ```

## Local checks

| Command | What it does |
| --- | --- |
| `just lint` | Runs style checker self-tests, style checks, `rustfmt`, and Clippy (matching CI) |
| `just check` | Compiles all supported feature combinations |
| `just test` | Runs nextest and doctest suites (requires `cargo-nextest`) |
| `just test-databases` | Runs the nextest suite on Fjall and SQLite at the same time and prints one summary |

- While working locally, run focused checks for the behavior you changed, then run `just lint`.
- Avoid running the general test suite on every edit or commit.
- Documentation-only changes need only reference and formatting checks.
- Every crate inherits the lint levels in `[workspace.lints]` of the root `Cargo.toml`; the
  unsafe code rules are in [STYLE.md](STYLE.md) section 12.

## Run selected tests

Most crates with multiple `tests/` files consolidate them into a single integration binary:

- `integration` in library crates,
- `regimes` in `apps/node`, organized under seven regime modules.

Run them with `cargo-nextest`, which executes every test in its own process.

- **Single file in a consolidated binary.** Select it by module prefix with
  `-E 'test(/^<file>::/)'`. In `apps/node`, include the regime prefix:

  ```bash
  cargo nextest run -p aruna --test regimes -E 'test(/^storage_regime::s3_operations::/)'
  ```

- **Separate integration test targets.** Crates such as `elabftw-sync` select tests by target name:

  ```bash
  cargo nextest run -p elabftw-sync --test bodies
  ```

## Pull requests and CI

- Opening or updating a PR runs the full check suite in parallel CI jobs against the latest commit.
- All required PR checks must pass before merge.
- A failed, partial, or outdated run is never a pass; re-run affected checks after fixes.
- CI uses the pinned Rust toolchain, independent workspaces, and bounded aggregate concurrency.

See [ci.yml](.github/workflows/ci.yml) for the upstream check matrix, including S3 and Docker
backend tests, dependency and shell checks, and deployment recipe verification. Local `just`
recipes cover a subset of CI.
